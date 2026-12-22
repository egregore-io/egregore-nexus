/**
 * T-1868 Slice 3a: Gateway-owned disposable `stream.db` for remote-viewer live state only.
 *
 * Contract (`docs/nexus-storage-layout.md`, `gateway/nexus-plugin.json.template`):
 * - Single-writer WAL SQLite owned exclusively by the privileged `gateway` plugin
 *   (`$NEXUS_HOME/gateway-plugin/stream.db`).
 * - Stores ONLY the latest snapshot and resume cursor per live session for reconnecting
 *   remote viewers (phone PWA / remote clients). Same-machine Lens uses local daemon IPC
 *   (T-1919 Slice 3) and has zero dependency on `stream.db`.
 * - Harness token deltas are relayed live in memory and NEVER persisted wholesale.
 * - Writes are coalesced in memory and flushed in short atomic batches every 50–100 ms.
 * - 24-hour bounded retention pruner deletes stale rows in small batches.
 * - Completely disposable: deleting `stream.db` and restarting never loses durable state.
 */

import { chmodSync, lstatSync, mkdirSync } from "node:fs";
import { homedir } from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { parseLocalGatewayStoreUrl } from "./config";

export const STREAM_DB_FILENAME = "stream.db" as const;
export const STREAM_DB_STATE_DIR = "gateway-plugin" as const;

/** Default 24-hour retention matching `gateway/nexus-plugin.json.template` `ownedFiles[0].retention`. */
export const DEFAULT_STREAM_DB_RETENTION_MS = 24 * 60 * 60 * 1000;
/** Default coalescing flush interval inside the required 50–100 ms window. */
export const DEFAULT_STREAM_FLUSH_INTERVAL_MS = 75;
export const MIN_STREAM_FLUSH_INTERVAL_MS = 50;
export const MAX_STREAM_FLUSH_INTERVAL_MS = 100;
/** Hard upper bound on a single latest-snapshot payload (256 KiB). */
export const DEFAULT_MAX_SNAPSHOT_BYTES = 256 * 1024;
export const DEFAULT_STREAM_PRUNE_BATCH_SIZE = 500;
export const DEFAULT_STREAM_BUSY_TIMEOUT_MS = 250;
export const MAX_STREAM_BUSY_TIMEOUT_MS = 1000;
export const DEFAULT_STREAM_MAX_RETRY_DELAY_MS = 500;
const MAX_SNAPSHOT_SCAN_NODES = 131_072;

/**
 * Exact 15 wholesale stream/projection/processing/runtime-lease tables classified `retire-review`
 * in `scripts/t1868/tables.txt` (9A1 inventory). None may be retired while recoverable gaps,
 * pending obligations, or active `hook_receipt_merge_inflight` leases still depend on them.
 */
export const GATEWAY_RETIRED_WHOLESALE_TABLES = Object.freeze([
  "durable_events",
  "durable_events_stats",
  "durable_queue_meta",
  "hook_receipt_merge_inflight",
  "hotcache_gaps",
  "processing_handoffs",
  "processing_jobs",
  "projection_after_commit_obligations",
  "projection_epoch_watermarks",
  "projection_events",
  "projection_events_stats",
  "projection_gaps",
  "projection_quarantine",
  "rendered_conversations",
  "rendered_messages",
] as const);

/** Legacy 24h cursor tables in `gateway.db` superseded by `stream.db`. */
export const GATEWAY_STREAM_REPLACED_CURSOR_TABLES = Object.freeze([
  "hotcache_cursors",
  "projection_cursors",
] as const);

const SAFE_ID_RE = /^[A-Za-z0-9._:@/-]{1,160}$/;

export class StreamDbError extends Error {
  constructor(
    public readonly code: "invalid" | "symlink_rejected" | "closed" | "payload_too_large" | "token_stream_forbidden",
    message: string,
  ) {
    super(message);
    this.name = "StreamDbError";
  }
}

export interface StreamLiveSnapshot {
  sessionId: string;
  agentId: string | null;
  daemonEpoch: string;
  lastSeq: number;
  snapshotJson: string;
  updatedAt: number;
}

export interface StreamViewerCursor {
  viewerId: string;
  sessionId: string;
  daemonEpoch: string;
  lastSeq: number;
  updatedAt: number;
}

export interface StreamViewerGap {
  id: number;
  viewerId: string;
  sessionId: string;
  fromSeq: number;
  toSeq: number;
  missedCount: number;
  reason: string;
  recordedAt: number;
}

export interface StreamDeveloperEvent {
  seq: number;
  topic: string;
  kind: "thread" | "dm";
  targetName: string;
  fromName: string | null;
  messageId: string;
  ts: number;
  recordedAt: number;
}

export interface StreamDbOptions {
  /** Absolute path to `stream.db` (or use `resolveGatewayStreamDbPath(nexusHome)`). */
  dbPath: string;
  /** Coalesced batch flush cadence in milliseconds (must be within [50, 100], default 75). */
  flushIntervalMs?: number;
  /** Retention window in milliseconds (default 24h). */
  retentionMs?: number;
  /** Maximum JSON byte size per live session snapshot (default 256 KiB). */
  maxSnapshotBytes?: number;
  /** Bounded SQLite busy_timeout in ms (within [1, 1000], default 250) so flushes never stall 5s. */
  busyTimeoutMs?: number;
  /** Maximum retry backoff delay in ms for transient lock errors during scheduled flushes (default 500). */
  maxRetryDelayMs?: number;
  /** Optional observer invoked when a scheduled flush hits a transient error and schedules retry. */
  onFlushError?: (error: unknown, consecutiveFailures: number) => void;
  /** Clock provider for deterministic testing. */
  now?: () => number;
}

export interface StreamDbStats {
  enqueuedSnapshots: number;
  coalescedSnapshots: number;
  enqueuedCursors: number;
  coalescedCursors: number;
  flushCount: number;
  flushErrors: number;
  consecutiveFlushFailures: number;
  flushedSnapshots: number;
  flushedCursors: number;
  prunedRows: number;
}

export function resolveGatewayStreamDbPath(nexusHome: string): string {
  return path.join(nexusHome, STREAM_DB_STATE_DIR, STREAM_DB_FILENAME);
}

function assertSafeId(value: string, field: string): void {
  if (typeof value !== "string" || !SAFE_ID_RE.test(value)) {
    throw new StreamDbError("invalid", `invalid stream.db ${field}`);
  }
}

function assertNonNegativeInt(value: number, field: string): void {
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new StreamDbError("invalid", `invalid stream.db ${field}`);
  }
}

function assertNotSymlinkIfExists(targetPath: string): void {
  try {
    const st = lstatSync(targetPath);
    if (st.isSymbolicLink()) {
      throw new StreamDbError("symlink_rejected", `refusing symlink at ${targetPath}`);
    }
  } catch (err) {
    if ((err as NodeJS.ErrnoException)?.code === "ENOENT") return;
    throw err;
  }
}

const FORBIDDEN_TOKEN_STREAM_KEYS = new Set([
  "tokenDeltas",
  "token_deltas",
  "rawStreamChunks",
  "raw_stream_chunks",
]);

function assertNoForbiddenTokenStreamKeys(root: unknown): void {
  const stack: unknown[] = [root];
  let visited = 0;
  while (stack.length > 0) {
    if (visited >= MAX_SNAPSHOT_SCAN_NODES) {
      // Fail closed — never return clean when unvisited nodes remain on the stack!
      throw new StreamDbError(
        "invalid",
        `snapshotJson exceeded safe JSON scan budget (${MAX_SNAPSHOT_SCAN_NODES} nodes)`,
      );
    }
    const cur = stack.pop();
    visited += 1;
    if (cur === null || typeof cur !== "object") continue;
    if (Array.isArray(cur)) {
      for (const item of cur) {
        if (item !== null && typeof item === "object") stack.push(item);
      }
      continue;
    }
    for (const [k, v] of Object.entries(cur as Record<string, unknown>)) {
      if (FORBIDDEN_TOKEN_STREAM_KEYS.has(k)) {
        throw new StreamDbError(
          "token_stream_forbidden",
          "stream.db stores only latest snapshots and cursors; wholesale token deltas are forbidden",
        );
      }
      if (v !== null && typeof v === "object") stack.push(v);
    }
  }
}

function validateSnapshotPayload(snapshotJson: string, maxBytes: number): void {
  if (typeof snapshotJson !== "string" || snapshotJson.length === 0) {
    throw new StreamDbError("invalid", "snapshotJson must be a non-empty JSON string");
  }
  const bytes = Buffer.byteLength(snapshotJson, "utf8");
  if (bytes > maxBytes) {
    throw new StreamDbError(
      "payload_too_large",
      `snapshotJson (${bytes} bytes) exceeds stream.db limit (${maxBytes} bytes)`,
    );
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(snapshotJson);
  } catch {
    throw new StreamDbError("invalid", "snapshotJson must be valid JSON");
  }
  assertNoForbiddenTokenStreamKeys(parsed);
}

const STREAM_DB_DDL = `
  CREATE TABLE IF NOT EXISTS stream_meta (
    key TEXT PRIMARY KEY,
    value_int BIGINT NOT NULL
  );

  CREATE TABLE IF NOT EXISTS stream_live_snapshots (
    session_id TEXT PRIMARY KEY,
    agent_id TEXT,
    daemon_epoch TEXT NOT NULL,
    last_seq BIGINT NOT NULL,
    snapshot_json TEXT NOT NULL,
    updated_at BIGINT NOT NULL
  );
  CREATE INDEX IF NOT EXISTS idx_stream_live_snapshots_updated
    ON stream_live_snapshots(updated_at);

  CREATE TABLE IF NOT EXISTS stream_viewer_cursors (
    viewer_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    daemon_epoch TEXT NOT NULL,
    last_seq BIGINT NOT NULL,
    updated_at BIGINT NOT NULL,
    PRIMARY KEY (viewer_id, session_id)
  );
  CREATE INDEX IF NOT EXISTS idx_stream_viewer_cursors_updated
    ON stream_viewer_cursors(updated_at);

  CREATE TABLE IF NOT EXISTS stream_viewer_gaps (
    id BIGINT PRIMARY KEY NOT NULL,
    viewer_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    from_seq BIGINT NOT NULL,
    to_seq BIGINT NOT NULL,
    missed_count BIGINT NOT NULL,
    reason TEXT NOT NULL,
    recorded_at BIGINT NOT NULL
  );
  CREATE INDEX IF NOT EXISTS idx_stream_viewer_gaps_lookup
    ON stream_viewer_gaps(viewer_id, session_id, id DESC);
  CREATE INDEX IF NOT EXISTS idx_stream_viewer_gaps_recorded
    ON stream_viewer_gaps(recorded_at);

  CREATE TABLE IF NOT EXISTS stream_developer_events (
    seq BIGINT PRIMARY KEY NOT NULL,
    topic TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('thread', 'dm')),
    target_name TEXT NOT NULL,
    from_name TEXT,
    message_id TEXT NOT NULL,
    ts BIGINT NOT NULL,
    recorded_at BIGINT NOT NULL,
    UNIQUE(topic, message_id)
  );
  CREATE INDEX IF NOT EXISTS idx_stream_developer_events_topic_seq
    ON stream_developer_events(topic, seq ASC);
  CREATE INDEX IF NOT EXISTS idx_stream_developer_events_recorded
    ON stream_developer_events(recorded_at);
`;

export class GatewayStreamDb {
  private readonly db: DatabaseSync;
  private readonly flushIntervalMs: number;
  private readonly retentionMs: number;
  private readonly maxSnapshotBytes: number;
  private readonly busyTimeoutMs: number;
  private readonly maxRetryDelayMs: number;
  private readonly onFlushError?: (error: unknown, consecutiveFailures: number) => void;
  private readonly now: () => number;

  private readonly pendingSnapshots = new Map<string, StreamLiveSnapshot>();
  private readonly pendingCursors = new Map<string, StreamViewerCursor>();
  private flushTimer: ReturnType<typeof setTimeout> | null = null;
  private closed = false;

  private readonly counters: StreamDbStats = {
    enqueuedSnapshots: 0,
    coalescedSnapshots: 0,
    enqueuedCursors: 0,
    coalescedCursors: 0,
    flushCount: 0,
    flushErrors: 0,
    consecutiveFlushFailures: 0,
    flushedSnapshots: 0,
    flushedCursors: 0,
    prunedRows: 0,
  };

  constructor(options: StreamDbOptions) {
    const flushIntervalMs = options.flushIntervalMs ?? DEFAULT_STREAM_FLUSH_INTERVAL_MS;
    if (
      !Number.isSafeInteger(flushIntervalMs) ||
      flushIntervalMs < MIN_STREAM_FLUSH_INTERVAL_MS ||
      flushIntervalMs > MAX_STREAM_FLUSH_INTERVAL_MS
    ) {
      throw new StreamDbError(
        "invalid",
        `flushIntervalMs must be an integer between ${MIN_STREAM_FLUSH_INTERVAL_MS} and ${MAX_STREAM_FLUSH_INTERVAL_MS}`,
      );
    }
    const retentionMs = options.retentionMs ?? DEFAULT_STREAM_DB_RETENTION_MS;
    if (!Number.isSafeInteger(retentionMs) || retentionMs <= 0) {
      throw new StreamDbError("invalid", "retentionMs must be a positive integer");
    }
    const maxSnapshotBytes = options.maxSnapshotBytes ?? DEFAULT_MAX_SNAPSHOT_BYTES;
    if (!Number.isSafeInteger(maxSnapshotBytes) || maxSnapshotBytes < 256) {
      throw new StreamDbError("invalid", "maxSnapshotBytes must be >= 256");
    }
    const busyTimeoutMs = options.busyTimeoutMs ?? DEFAULT_STREAM_BUSY_TIMEOUT_MS;
    if (
      !Number.isSafeInteger(busyTimeoutMs) ||
      busyTimeoutMs < 1 ||
      busyTimeoutMs > MAX_STREAM_BUSY_TIMEOUT_MS
    ) {
      throw new StreamDbError(
        "invalid",
        `busyTimeoutMs must be an integer between 1 and ${MAX_STREAM_BUSY_TIMEOUT_MS}`,
      );
    }
    const maxRetryDelayMs = options.maxRetryDelayMs ?? DEFAULT_STREAM_MAX_RETRY_DELAY_MS;
    if (!Number.isSafeInteger(maxRetryDelayMs) || maxRetryDelayMs < flushIntervalMs) {
      throw new StreamDbError(
        "invalid",
        `maxRetryDelayMs must be an integer >= flushIntervalMs (${flushIntervalMs})`,
      );
    }

    const absPath = path.resolve(options.dbPath);
    const parentDir = path.dirname(absPath);
    assertNotSymlinkIfExists(parentDir);
    mkdirSync(parentDir, { recursive: true, mode: 0o700 });
    assertNotSymlinkIfExists(parentDir);
    assertNotSymlinkIfExists(absPath);
    assertNotSymlinkIfExists(`${absPath}-wal`);
    assertNotSymlinkIfExists(`${absPath}-shm`);

    this.flushIntervalMs = flushIntervalMs;
    this.retentionMs = retentionMs;
    this.maxSnapshotBytes = maxSnapshotBytes;
    this.busyTimeoutMs = busyTimeoutMs;
    this.maxRetryDelayMs = maxRetryDelayMs;
    this.onFlushError = options.onFlushError;
    this.now = options.now ?? (() => Date.now());

    this.db = new DatabaseSync(absPath, { timeout: this.busyTimeoutMs });
    try {
      chmodSync(absPath, 0o600);
    } catch {
      // Best-effort owner-only permissions on platforms that support chmod.
    }
    this.db.exec(`
      PRAGMA journal_mode = WAL;
      PRAGMA synchronous = NORMAL;
      PRAGMA busy_timeout = ${this.busyTimeoutMs};
      PRAGMA trusted_schema = OFF;
      PRAGMA temp_store = MEMORY;
    `);
    this.db.exec(STREAM_DB_DDL);
  }

  private ensureOpen(): void {
    if (this.closed) {
      throw new StreamDbError("closed", "GatewayStreamDb is closed");
    }
  }

  private scheduleFlush(delayMs = this.flushIntervalMs): void {
    if (this.flushTimer !== null || this.closed) return;
    this.flushTimer = setTimeout(() => {
      this.flushTimer = null;
      if (this.closed) return;
      try {
        this.flushNow();
      } catch (err) {
        // Never throw uncaught from scheduled timer: preserve pending snapshots/cursors and
        // retry with bounded exponential backoff so updates commit once the lock releases.
        this.counters.flushErrors += 1;
        this.counters.consecutiveFlushFailures += 1;
        this.onFlushError?.(err, this.counters.consecutiveFlushFailures);
        if (!this.closed && (this.pendingSnapshots.size > 0 || this.pendingCursors.size > 0)) {
          const factor = 2 ** Math.min(6, this.counters.consecutiveFlushFailures - 1);
          const nextDelay = Math.min(this.maxRetryDelayMs, this.flushIntervalMs * factor);
          this.scheduleFlush(nextDelay);
        }
      }
    }, delayMs);
    this.flushTimer.unref?.();
  }

  /**
   * Queue a latest-snapshot update for coalesced 50–100 ms WAL flush.
   * Rejects wholesale token deltas and oversized payloads fail-closed.
   */
  enqueueSnapshot(snapshot: StreamLiveSnapshot): void {
    this.ensureOpen();
    assertSafeId(snapshot.sessionId, "sessionId");
    if (snapshot.agentId !== null) assertSafeId(snapshot.agentId, "agentId");
    assertSafeId(snapshot.daemonEpoch, "daemonEpoch");
    assertNonNegativeInt(snapshot.lastSeq, "lastSeq");
    assertNonNegativeInt(snapshot.updatedAt, "updatedAt");
    validateSnapshotPayload(snapshot.snapshotJson, this.maxSnapshotBytes);

    this.counters.enqueuedSnapshots += 1;
    const prev = this.pendingSnapshots.get(snapshot.sessionId);
    if (prev) {
      this.counters.coalescedSnapshots += 1;
      if (prev.daemonEpoch === snapshot.daemonEpoch && snapshot.lastSeq <= prev.lastSeq) {
        return;
      }
    }
    this.pendingSnapshots.set(snapshot.sessionId, { ...snapshot });
    this.scheduleFlush();
  }

  /** Queue a remote-viewer resume cursor update for coalesced 50–100 ms WAL flush. */
  enqueueViewerCursor(cursor: StreamViewerCursor): void {
    this.ensureOpen();
    assertSafeId(cursor.viewerId, "viewerId");
    assertSafeId(cursor.sessionId, "sessionId");
    assertSafeId(cursor.daemonEpoch, "daemonEpoch");
    assertNonNegativeInt(cursor.lastSeq, "lastSeq");
    assertNonNegativeInt(cursor.updatedAt, "updatedAt");

    this.counters.enqueuedCursors += 1;
    const key = `${cursor.viewerId}\u0000${cursor.sessionId}`;
    const prev = this.pendingCursors.get(key);
    if (prev) {
      this.counters.coalescedCursors += 1;
      if (prev.daemonEpoch === cursor.daemonEpoch && cursor.lastSeq < prev.lastSeq) {
        return;
      }
    }
    this.pendingCursors.set(key, { ...cursor });
    this.scheduleFlush();
  }

  /** Flush all coalesced snapshots and viewer cursors in one short atomic WAL transaction. */
  flushNow(): { snapshots: number; cursors: number } {
    this.ensureOpen();
    if (this.flushTimer !== null) {
      clearTimeout(this.flushTimer);
      this.flushTimer = null;
    }
    const snapshots = [...this.pendingSnapshots.values()];
    const cursors = [...this.pendingCursors.values()];
    if (snapshots.length === 0 && cursors.length === 0) {
      return { snapshots: 0, cursors: 0 };
    }

    const upsertSnapshot = this.db.prepare(`
      INSERT INTO stream_live_snapshots (
        session_id, agent_id, daemon_epoch, last_seq, snapshot_json, updated_at
      ) VALUES (?, ?, ?, ?, ?, ?)
      ON CONFLICT(session_id) DO UPDATE SET
        agent_id = excluded.agent_id,
        daemon_epoch = excluded.daemon_epoch,
        last_seq = excluded.last_seq,
        snapshot_json = excluded.snapshot_json,
        updated_at = excluded.updated_at
      WHERE stream_live_snapshots.daemon_epoch != excluded.daemon_epoch
         OR excluded.last_seq > stream_live_snapshots.last_seq
    `);
    const upsertCursor = this.db.prepare(`
      INSERT INTO stream_viewer_cursors (
        viewer_id, session_id, daemon_epoch, last_seq, updated_at
      ) VALUES (?, ?, ?, ?, ?)
      ON CONFLICT(viewer_id, session_id) DO UPDATE SET
        daemon_epoch = excluded.daemon_epoch,
        last_seq = excluded.last_seq,
        updated_at = excluded.updated_at
      WHERE stream_viewer_cursors.daemon_epoch != excluded.daemon_epoch
         OR excluded.last_seq >= stream_viewer_cursors.last_seq
    `);

    let inTx = false;
    try {
      this.db.exec("BEGIN IMMEDIATE");
      inTx = true;
      for (const s of snapshots) {
        upsertSnapshot.run(
          s.sessionId,
          s.agentId,
          s.daemonEpoch,
          s.lastSeq,
          s.snapshotJson,
          s.updatedAt,
        );
      }
      for (const c of cursors) {
        upsertCursor.run(c.viewerId, c.sessionId, c.daemonEpoch, c.lastSeq, c.updatedAt);
      }
      this.db.exec("COMMIT");
      inTx = false;
    } catch (err) {
      if (inTx) {
        try {
          this.db.exec("ROLLBACK");
        } catch {
          // Ignore rollback error if SQLite already rolled back.
        }
      }
      throw err;
    }

    // Clear pending maps strictly AFTER COMMIT succeeds so transient SQLite errors never drop state.
    this.pendingSnapshots.clear();
    this.pendingCursors.clear();

    this.counters.consecutiveFlushFailures = 0;
    this.counters.flushCount += 1;
    this.counters.flushedSnapshots += snapshots.length;
    this.counters.flushedCursors += cursors.length;
    return { snapshots: snapshots.length, cursors: cursors.length };
  }

  getLatestSnapshot(sessionId: string): StreamLiveSnapshot | null {
    this.ensureOpen();
    assertSafeId(sessionId, "sessionId");
    const pending = this.pendingSnapshots.get(sessionId);
    const row = this.db
      .prepare(
        `SELECT session_id, agent_id, daemon_epoch, last_seq, snapshot_json, updated_at
         FROM stream_live_snapshots WHERE session_id = ? LIMIT 1`,
      )
      .get(sessionId) as Record<string, unknown> | undefined;
    const stored: StreamLiveSnapshot | null = row
      ? {
          sessionId: String(row.session_id),
          agentId: row.agent_id === null ? null : String(row.agent_id),
          daemonEpoch: String(row.daemon_epoch),
          lastSeq: Number(row.last_seq),
          snapshotJson: String(row.snapshot_json),
          updatedAt: Number(row.updated_at),
        }
      : null;
    if (!pending) return stored;
    if (!stored) return { ...pending };
    if (pending.daemonEpoch !== stored.daemonEpoch || pending.lastSeq >= stored.lastSeq) {
      return { ...pending };
    }
    return stored;
  }

  getViewerCursor(viewerId: string, sessionId: string): StreamViewerCursor | null {
    this.ensureOpen();
    assertSafeId(viewerId, "viewerId");
    assertSafeId(sessionId, "sessionId");
    const pending = this.pendingCursors.get(`${viewerId}\u0000${sessionId}`);
    const row = this.db
      .prepare(
        `SELECT viewer_id, session_id, daemon_epoch, last_seq, updated_at
         FROM stream_viewer_cursors WHERE viewer_id = ? AND session_id = ? LIMIT 1`,
      )
      .get(viewerId, sessionId) as Record<string, unknown> | undefined;
    const stored: StreamViewerCursor | null = row
      ? {
          viewerId: String(row.viewer_id),
          sessionId: String(row.session_id),
          daemonEpoch: String(row.daemon_epoch),
          lastSeq: Number(row.last_seq),
          updatedAt: Number(row.updated_at),
        }
      : null;
    if (!pending) return stored;
    if (!stored) return { ...pending };
    if (pending.daemonEpoch !== stored.daemonEpoch || pending.lastSeq >= stored.lastSeq) {
      return { ...pending };
    }
    return stored;
  }

  recordViewerGap(gap: Omit<StreamViewerGap, "id">): StreamViewerGap {
    this.ensureOpen();
    assertSafeId(gap.viewerId, "viewerId");
    assertSafeId(gap.sessionId, "sessionId");
    assertSafeId(gap.reason, "reason");
    assertNonNegativeInt(gap.fromSeq, "fromSeq");
    assertNonNegativeInt(gap.toSeq, "toSeq");
    if (gap.toSeq < gap.fromSeq) {
      throw new StreamDbError("invalid", "gap toSeq must be >= fromSeq");
    }
    assertNonNegativeInt(gap.missedCount, "missedCount");
    assertNonNegativeInt(gap.recordedAt, "recordedAt");

    this.db.exec("BEGIN IMMEDIATE");
    try {
      // Durable high-water mark prevents gap ID reuse after 24h pruning sweeps.
      const hwmRow = this.db
        .prepare("SELECT value_int FROM stream_meta WHERE key = 'gap_id_hwm'")
        .get() as { value_int: number } | undefined;
      const maxRow = this.db
        .prepare("SELECT COALESCE(MAX(id), 0) AS max_id FROM stream_viewer_gaps")
        .get() as { max_id: number };
      const id = Math.max(Number(hwmRow?.value_int ?? 0), Number(maxRow.max_id)) + 1;
      this.db
        .prepare(
          `INSERT INTO stream_meta (key, value_int) VALUES ('gap_id_hwm', ?)
           ON CONFLICT(key) DO UPDATE SET value_int = excluded.value_int`,
        )
        .run(id);
      this.db
        .prepare(
          `INSERT INTO stream_viewer_gaps (
             id, viewer_id, session_id, from_seq, to_seq, missed_count, reason, recorded_at
           ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
        )
        .run(
          id,
          gap.viewerId,
          gap.sessionId,
          gap.fromSeq,
          gap.toSeq,
          gap.missedCount,
          gap.reason,
          gap.recordedAt,
        );
      this.db.exec("COMMIT");
      return { id, ...gap };
    } catch (err) {
      this.db.exec("ROLLBACK");
      throw err;
    }
  }

  listViewerGaps(viewerId: string, sessionId: string, limit = 50): StreamViewerGap[] {
    this.ensureOpen();
    assertSafeId(viewerId, "viewerId");
    assertSafeId(sessionId, "sessionId");
    const bounded = Math.max(1, Math.min(500, Math.trunc(limit)));
    const rows = this.db
      .prepare(
        `SELECT id, viewer_id, session_id, from_seq, to_seq, missed_count, reason, recorded_at
         FROM stream_viewer_gaps
         WHERE viewer_id = ? AND session_id = ?
         ORDER BY id DESC LIMIT ?`,
      )
      .all(viewerId, sessionId, bounded) as Array<Record<string, unknown>>;
    return rows.map((row) => ({
      id: Number(row.id),
      viewerId: String(row.viewer_id),
      sessionId: String(row.session_id),
      fromSeq: Number(row.from_seq),
      toSeq: Number(row.to_seq),
      missedCount: Number(row.missed_count),
      reason: String(row.reason),
      recordedAt: Number(row.recorded_at),
    }));
  }

  /**
   * Append a developer message metadata envelope with a strictly monotonic `seq` allocated from
   * `stream_meta('developer_event_seq_hwm')`. Idempotent per `(topic, messageId)`, and immune to
   * 24h retention deletes or late inserts with earlier `ts`.
   */
  appendDeveloperEvent(event: Omit<StreamDeveloperEvent, "seq">): StreamDeveloperEvent {
    this.ensureOpen();
    if (typeof event.topic !== "string" || event.topic.length === 0 || event.topic.length > 512) {
      throw new StreamDbError("invalid", "invalid stream.db developer event topic");
    }
    if (event.kind !== "thread" && event.kind !== "dm") {
      throw new StreamDbError("invalid", "invalid stream.db developer event kind");
    }
    if (typeof event.targetName !== "string" || event.targetName.length === 0 || event.targetName.length > 512) {
      throw new StreamDbError("invalid", "invalid stream.db developer event targetName");
    }
    if (typeof event.messageId !== "string" || event.messageId.length === 0 || event.messageId.length > 512) {
      throw new StreamDbError("invalid", "invalid stream.db developer event messageId");
    }
    assertNonNegativeInt(event.ts, "ts");
    assertNonNegativeInt(event.recordedAt, "recordedAt");

    this.db.exec("BEGIN IMMEDIATE");
    try {
      const existing = this.db
        .prepare(
          `SELECT seq, topic, kind, target_name, from_name, message_id, ts, recorded_at
           FROM stream_developer_events
           WHERE topic = ? AND message_id = ? LIMIT 1`,
        )
        .get(event.topic, event.messageId) as Record<string, unknown> | undefined;
      if (existing) {
        this.db.exec("COMMIT");
        return {
          seq: Number(existing.seq),
          topic: String(existing.topic),
          kind: existing.kind === "dm" ? "dm" : "thread",
          targetName: String(existing.target_name),
          fromName: existing.from_name === null || existing.from_name === undefined ? null : String(existing.from_name),
          messageId: String(existing.message_id),
          ts: Number(existing.ts),
          recordedAt: Number(existing.recorded_at),
        };
      }
      const hwmRow = this.db
        .prepare("SELECT value_int FROM stream_meta WHERE key = 'developer_event_seq_hwm'")
        .get() as { value_int: number } | undefined;
      const maxRow = this.db
        .prepare("SELECT COALESCE(MAX(seq), 0) AS max_seq FROM stream_developer_events")
        .get() as { max_seq: number };
      const seq = Math.max(Number(hwmRow?.value_int ?? 0), Number(maxRow.max_seq)) + 1;
      this.db
        .prepare(
          `INSERT INTO stream_meta (key, value_int) VALUES ('developer_event_seq_hwm', ?)
           ON CONFLICT(key) DO UPDATE SET value_int = excluded.value_int`,
        )
        .run(seq);
      this.db
        .prepare(
          `INSERT INTO stream_developer_events (
             seq, topic, kind, target_name, from_name, message_id, ts, recorded_at
           ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
        )
        .run(
          seq,
          event.topic,
          event.kind,
          event.targetName,
          event.fromName,
          event.messageId,
          event.ts,
          event.recordedAt,
        );
      this.db.exec("COMMIT");
      return { seq, ...event };
    } catch (err) {
      this.db.exec("ROLLBACK");
      throw err;
    }
  }

  /** Read developer message metadata envelopes strictly after `afterSeq` in monotonic `seq` order. */
  readDeveloperEvents(topic: string, afterSeq: number, limit = 200): StreamDeveloperEvent[] {
    this.ensureOpen();
    if (typeof topic !== "string" || topic.length === 0 || topic.length > 512) {
      throw new StreamDbError("invalid", "invalid stream.db developer event topic");
    }
    assertNonNegativeInt(afterSeq, "afterSeq");
    const bounded = Math.max(1, Math.min(1000, Math.trunc(limit)));
    const rows = this.db
      .prepare(
        `SELECT seq, topic, kind, target_name, from_name, message_id, ts, recorded_at
         FROM stream_developer_events
         WHERE topic = ? AND seq > ?
         ORDER BY seq ASC LIMIT ?`,
      )
      .all(topic, afterSeq, bounded) as Array<Record<string, unknown>>;
    return rows.map((row) => ({
      seq: Number(row.seq),
      topic: String(row.topic),
      kind: row.kind === "dm" ? "dm" : "thread",
      targetName: String(row.target_name),
      fromName: row.from_name === null || row.from_name === undefined ? null : String(row.from_name),
      messageId: String(row.message_id),
      ts: Number(row.ts),
      recordedAt: Number(row.recorded_at),
    }));
  }

  /**
   * Bounded 24-hour retention sweep across snapshots, viewer cursors, gaps, and developer events.
   * Deletes at most `batchSize` rows per table in one short transaction without resetting HWM seqs.
   */
  pruneExpired(nowMs = this.now(), batchSize = DEFAULT_STREAM_PRUNE_BATCH_SIZE): {
    snapshots: number;
    cursors: number;
    gaps: number;
    developerEvents: number;
    total: number;
    hasMore: boolean;
  } {
    this.ensureOpen();
    assertNonNegativeInt(nowMs, "nowMs");
    const limit = Math.max(1, Math.min(5000, Math.trunc(batchSize)));
    const cutoff = Math.max(0, nowMs - this.retentionMs);

    // Drop expired in-memory pending entries so they cannot resurrect after pruning.
    for (const [k, snap] of this.pendingSnapshots.entries()) {
      if (snap.updatedAt < cutoff) this.pendingSnapshots.delete(k);
    }
    for (const [k, cur] of this.pendingCursors.entries()) {
      if (cur.updatedAt < cutoff) this.pendingCursors.delete(k);
    }

    this.db.exec("BEGIN IMMEDIATE");
    try {
      const s = Number(
        this.db
          .prepare(
            `DELETE FROM stream_live_snapshots
             WHERE session_id IN (
               SELECT session_id FROM stream_live_snapshots
               WHERE updated_at < ? ORDER BY updated_at ASC LIMIT ?
             )`,
          )
          .run(cutoff, limit).changes ?? 0,
      );
      const c = Number(
        this.db
          .prepare(
            `DELETE FROM stream_viewer_cursors
             WHERE (viewer_id, session_id) IN (
               SELECT viewer_id, session_id FROM stream_viewer_cursors
               WHERE updated_at < ? ORDER BY updated_at ASC LIMIT ?
             )`,
          )
          .run(cutoff, limit).changes ?? 0,
      );
      const g = Number(
        this.db
          .prepare(
            `DELETE FROM stream_viewer_gaps
             WHERE id IN (
               SELECT id FROM stream_viewer_gaps
               WHERE recorded_at < ? ORDER BY recorded_at ASC LIMIT ?
             )`,
          )
          .run(cutoff, limit).changes ?? 0,
      );
      const d = Number(
        this.db
          .prepare(
            `DELETE FROM stream_developer_events
             WHERE seq IN (
               SELECT seq FROM stream_developer_events
               WHERE recorded_at < ? ORDER BY recorded_at ASC LIMIT ?
             )`,
          )
          .run(cutoff, limit).changes ?? 0,
      );
      this.db.exec("COMMIT");
      const total = s + c + g + d;
      this.counters.prunedRows += total;
      return {
        snapshots: s,
        cursors: c,
        gaps: g,
        developerEvents: d,
        total,
        hasMore: s === limit || c === limit || g === limit || d === limit,
      };
    } catch (err) {
      this.db.exec("ROLLBACK");
      throw err;
    }
  }

  listTableNames(): string[] {
    this.ensureOpen();
    const rows = this.db
      .prepare("SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT GLOB 'sqlite_*' ORDER BY name")
      .all() as Array<{ name: string }>;
    return rows.map((r) => r.name);
  }

  journalMode(): string {
    this.ensureOpen();
    const row = this.db.prepare("PRAGMA journal_mode").get() as { journal_mode: string };
    return String(row.journal_mode).toLowerCase();
  }

  stats(): StreamDbStats {
    return { ...this.counters };
  }

  close(): void {
    if (this.closed) return;
    if (this.flushTimer !== null) {
      clearTimeout(this.flushTimer);
      this.flushTimer = null;
    }
    try {
      this.flushNow();
    } catch {
      // Best-effort flush on disposable stream.db shutdown; never leave handle open.
    } finally {
      this.closed = true;
      this.db.close();
    }
  }
}

let sharedStreamDb: GatewayStreamDb | undefined;
let sharedStreamDbPath: string | undefined;
const boundStreamDbByClient = new WeakMap<object, GatewayStreamDb>();

export function resolveDefaultGatewayStreamDbPath(env: NodeJS.ProcessEnv = process.env): string {
  const explicit = env.NEXUS_STREAM_DB_PATH?.trim();
  if (explicit) {
    try {
      const parsed = parseLocalGatewayStoreUrl(explicit);
      if (parsed.kind === "file") {
        return path.resolve(parsed.path);
      }
      return ":memory:";
    } catch {
      return path.resolve(explicit.startsWith("file:") ? explicit.slice("file:".length) : explicit);
    }
  }
  const nexusHome = env.NEXUS_HOME?.trim() || path.join(homedir(), ".nexus");
  return resolveGatewayStreamDbPath(nexusHome);
}

/**
 * Resolve the filesystem path of the configured Gateway `stream.db` for a given `env`,
 * returning `null` when configured for an in-memory database (or when neither
 * `NEXUS_STREAM_DB_PATH` nor `NEXUS_HOME` is present and `requireExplicitOrHome` is true).
 */
export function resolveConfiguredGatewayStreamDbFile(
  env: NodeJS.ProcessEnv = process.env,
  opts?: { nexusHomeFallback?: string | null; requireExplicitOrHome?: boolean },
): string | null {
  const explicit = env.NEXUS_STREAM_DB_PATH?.trim();
  if (explicit) {
    const resolved = resolveDefaultGatewayStreamDbPath(env);
    return resolved === ":memory:" ? null : resolved;
  }
  const home = env.NEXUS_HOME?.trim() || opts?.nexusHomeFallback?.trim() || "";
  if (!home) {
    if (opts?.requireExplicitOrHome) return null;
    return resolveDefaultGatewayStreamDbPath(env);
  }
  return path.resolve(resolveGatewayStreamDbPath(home));
}

/** Return the process-wide Gateway-owned `stream.db` handle (lazily opened). */
export function getSharedGatewayStreamDb(env: NodeJS.ProcessEnv = process.env): GatewayStreamDb {
  const targetPath = resolveDefaultGatewayStreamDbPath(env);
  if (sharedStreamDb && sharedStreamDbPath === targetPath) {
    return sharedStreamDb;
  }
  if (sharedStreamDb) {
    sharedStreamDb.close();
    sharedStreamDb = undefined;
  }
  sharedStreamDb = new GatewayStreamDb({ dbPath: targetPath });
  sharedStreamDbPath = targetPath;
  return sharedStreamDb;
}

/** Close the process-wide `stream.db` handle on shutdown or test cleanup. */
export function closeSharedGatewayStreamDb(): void {
  if (!sharedStreamDb) return;
  try {
    sharedStreamDb.close();
  } finally {
    sharedStreamDb = undefined;
    sharedStreamDbPath = undefined;
  }
}

/** Associate a `GatewayStreamDb` instance with a store `Client` (used in tests and service wiring). */
export function bindGatewayStreamDb(client: object, streamDb: GatewayStreamDb): void {
  boundStreamDbByClient.set(client, streamDb);
}

/** Look up a `GatewayStreamDb` explicitly bound to a store `Client`. */
export function getBoundGatewayStreamDb(client: object): GatewayStreamDb | undefined {
  return boundStreamDbByClient.get(client);
}
