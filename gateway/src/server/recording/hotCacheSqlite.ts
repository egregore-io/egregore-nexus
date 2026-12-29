import { randomBytes } from "node:crypto";
import { EventEmitter } from "node:events";
import {
  chmodSync, closeSync, constants as fsConstants, existsSync, lstatSync, mkdirSync,
  openSync, readdirSync, rmSync, statSync,
} from "node:fs";
import { dirname, isAbsolute, join, resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { DatabaseSync, type StatementSync } from "node:sqlite";

import type { WorkerCloseMode } from "../hooks/persistentProcessRunner";
import { RecordingError } from "./config";
import {
  formatWin32VerdictDetail,
  logWin32Refusal,
  protectAndVerifyWin32Paths,
  protectWin32Paths,
  verifyWin32BatchSecurity,
  verifyWin32PathSecurity,
  type Win32PathTarget,
  type Win32ProtectEntry,
  type Win32SecurityVerdict,
} from "./windowsPrivateFiles";
import {
  InMemoryHotCacheCursorRepo,
  type HotCacheCursor,
  type HotCacheCursorStore,
  type HotCacheGap,
} from "../store/repos/hotCacheCursors";

export const DEFAULT_MAX_CHUNK_BYTES = 64 * 1024 * 1024; // 64 MiB per WAL chunk
export const DEFAULT_MAX_CHUNKS = 4; // 64 MiB x 4 = 256 MiB default cap
export const MIN_HOTCACHE_CHUNKS = 2; // 64 MiB x 2 = 128 MiB rotation minimum
export const MAX_HOTCACHE_CHUNKS = 16; // 64 MiB x 16 = 1 GiB max at default chunk size
export const MAX_HOTCACHE_TOTAL_BYTES = 1024 * 1024 * 1024; // 1 GiB hard ceiling
export const DEFAULT_BATCH_SIZE = 250;
export const DEFAULT_BATCH_BYTES = 4 * 1024 * 1024; // 4 MiB
export const DEFAULT_FLUSH_INTERVAL_MS = 750; // Within 500ms-1s target

const CHUNK_FILENAME_RE = /^gateway-cache-([0-9a-f]{16})-([0-9]{6})\.sqlite$/;
const STREAM_JOURNAL_FILENAME = "stream.db";
const SAFE_CONSUMER_ID_RE = /^[A-Za-z0-9._:-]{1,128}$/;

export interface HotCacheInFlightBatch {
  consumerId: string;
  laneKey: string;
  firstSeq: number;
  lastSeq: number;
  epoch: string;
  chunkId: string;
  seqs: number[];
  checkpoint: string;
  status: "inflight" | "settled" | "evicted_partial";
  createdMs: number;
}

export interface HotCacheConsumerSpec {
  id: string;
  blocking: boolean;
  /** Required when blocking === true (used in Slice 3 blocking gate). */
  timeoutMs?: number;
  onTimeout?: "block" | "allow";
  lanes?: "all" | ((laneKey: string) => boolean);
}

export interface HotCacheEventInput {
  laneKey: string;
  eventKind: string;
  invocationId: string;
  payload: Buffer | Uint8Array | string | unknown;
  createdMs?: number;
}

export interface HotCacheEventRow {
  epoch: string;
  chunkId: string;
  seq: number;
  laneKey: string;
  eventKind: string;
  invocationId: string;
  createdMs: number;
  payload: Buffer;
}

export interface HotCacheAppendNotice {
  epoch: string;
  chunkId: string;
  seq: number;
  laneKey: string;
  eventKind: string;
  invocationId: string;
  createdMs: number;
}

export interface HotCacheConsumerHealth {
  consumerId: string;
  blocking: boolean;
  epoch: string;
  chunkId: string;
  lastSeq: number;
  lag: number;
  gapCount: number;
  lastGap: HotCacheGap | null;
  degraded: boolean;
}

export interface HotCacheStoreOptions {
  /** Absolute directory path for rotated 64 MiB x 16 WAL chunks (enforced 0700). Omit with inMemory=true for tests. */
  rootDir?: string;
  /** Ephemeral single :memory: SQLite chunk for standalone unit tests without disk state. */
  inMemory?: boolean;
  /** Target byte size per active chunk before rotating. Default: 64 MiB. */
  maxChunkBytes?: number;
  /** Maximum retained chunks (1 GiB cap = 64 MiB x 16). Default: 16. */
  maxChunks?: number;
  /** Durable cursor & gap store (typically GatewayHotCacheCursorRepo backed by gateway.db). */
  cursorStore?: HotCacheCursorStore;
  /** Optional wall-clock ms provider. Default: Date.now. */
  nowMs?: () => number;
}

interface ChunkMeta {
  chunkId: string;
  index: number;
  path: string;
  closed: boolean;
  minSeq: number;
  maxSeq: number;
  rowCount: number;
  minMs: number;
  maxMs: number;
  approxBytes: number;
}

interface RegisteredConsumer {
  spec: HotCacheConsumerSpec;
  lastSeq: number;
  durableSeq: number;
  chunkId: string;
  gapCount: number;
  lastGap: HotCacheGap | null;
  degraded: boolean;
}

export function isPrivateModeForPlatform(
  mode: number,
  platform: NodeJS.Platform = process.platform,
): boolean {
  // Windows NTFS ACLs govern user-profile privacy; Node.js stat.mode always
  // synthesizes 0o777/0o666 on win32 regardless of the effective DACL.
  if (platform === "win32") return true;
  return (mode & 0o077) === 0;
}

function throwHotCacheWin32Refusal(verdict: Win32SecurityVerdict): never {
  logWin32Refusal("recording_hotcache_permissions_invalid", verdict);
  throw new RecordingError(
    "recording_hotcache_permissions_invalid",
    503,
    formatWin32VerdictDetail(verdict),
  );
}

function assertPrivateDir(dir: string): void {
  if (!isAbsolute(dir) || resolve(dir) !== dir) {
    throw new RecordingError("recording_hotcache_configuration_invalid");
  }
  let info;
  try {
    info = lstatSync(dir);
  } catch {
    throw new RecordingError("recording_hotcache_permissions_invalid");
  }
  if (info.isSymbolicLink() || !info.isDirectory()) {
    throw new RecordingError("recording_hotcache_permissions_invalid");
  }
  if (process.platform === "win32") {
    const verdict = verifyWin32PathSecurity(dir, { isDir: true, privateLeaf: true });
    if (!verdict.ok) {
      throwHotCacheWin32Refusal(verdict);
    }
    return;
  }
  const uid = process.getuid?.();
  if (
    (uid !== undefined && info.uid !== uid)
    || !isPrivateModeForPlatform(info.mode)
  ) {
    throw new RecordingError("recording_hotcache_permissions_invalid");
  }
}

function ensurePrivateDir(dir: string): void {
  if (!isAbsolute(dir) || resolve(dir) !== dir) {
    throw new RecordingError("recording_hotcache_configuration_invalid");
  }
  if (!existsSync(dir)) {
    if (process.platform === "win32") {
      // Verify the deepest existing ancestor is safe (no reparse points / untrusted writers)
      // before creating any directories, and never alter ACLs on pre-existing parents.
      let ancestor = dirname(dir);
      while (ancestor !== dirname(ancestor) && !existsSync(ancestor)) {
        ancestor = dirname(ancestor);
      }
      const ancestorVerdict = verifyWin32PathSecurity(ancestor, { isDir: true, privateLeaf: false });
      if (!ancestorVerdict.ok) {
        throwHotCacheWin32Refusal(ancestorVerdict);
      }
      mkdirSync(dir, { recursive: true, mode: 0o700 });
      const protectedVerdict = protectWin32Paths([{ path: dir, isDir: true }]);
      if (!protectedVerdict.ok) {
        throwHotCacheWin32Refusal(protectedVerdict);
      }
    } else {
      mkdirSync(dir, { recursive: true, mode: 0o700 });
      chmodSync(dir, 0o700);
    }
  }
  assertPrivateDir(dir);
}

function assertPrivateFile(filePath: string): void {
  let info;
  try {
    info = lstatSync(filePath);
  } catch {
    throw new RecordingError("recording_hotcache_permissions_invalid");
  }
  if (info.isSymbolicLink() || !info.isFile() || info.nlink !== 1) {
    throw new RecordingError("recording_hotcache_permissions_invalid");
  }
  if (process.platform === "win32") {
    const verdict = verifyWin32PathSecurity(filePath, { isDir: false, privateLeaf: true });
    if (!verdict.ok) {
      throwHotCacheWin32Refusal(verdict);
    }
    return;
  }
  const uid = process.getuid?.();
  if (
    (uid !== undefined && info.uid !== uid)
    || !isPrivateModeForPlatform(info.mode)
  ) {
    throw new RecordingError("recording_hotcache_permissions_invalid");
  }
}

function createPrivateEmptyFile(filePath: string, deferWin32Acl = false): void {
  const fd = openSync(
    filePath,
    fsConstants.O_WRONLY | fsConstants.O_CREAT | fsConstants.O_EXCL,
    0o600,
  );
  closeSync(fd);
  if (process.platform === "win32") {
    if (deferWin32Acl) return;
    const verdict = protectAndVerifyWin32Paths(
      [{ path: filePath, isDir: false }],
      [{ path: filePath, isDir: false, privateLeaf: true }],
    );
    if (!verdict.ok) {
      throwHotCacheWin32Refusal(verdict);
    }
    return;
  }
  chmodSync(filePath, 0o600);
  assertPrivateFile(filePath);
}

function collectSqliteCandidateFiles(basePath: string): string[] {
  const candidates: string[] = [];
  for (const suffix of ["", "-wal", "-shm"] as const) {
    const candidate = `${basePath}${suffix}`;
    if (!existsSync(candidate)) continue;
    const info = lstatSync(candidate);
    if (info.isSymbolicLink() || !info.isFile() || info.nlink !== 1) {
      throw new RecordingError("recording_hotcache_permissions_invalid");
    }
    candidates.push(candidate);
  }
  return candidates;
}

function enforcePrivateSqliteFiles(basePath: string): void {
  const candidates = collectSqliteCandidateFiles(basePath);
  if (candidates.length === 0) return;
  if (process.platform === "win32") {
    const verdict = protectAndVerifyWin32Paths(
      candidates.map((path) => ({ path, isDir: false })),
      candidates.map((path) => ({ path, isDir: false, privateLeaf: true })),
    );
    if (!verdict.ok) {
      throwHotCacheWin32Refusal(verdict);
    }
    return;
  }
  for (const candidate of candidates) {
    chmodSync(candidate, 0o600);
    assertPrivateFile(candidate);
  }
}

function chunkDiskBytes(basePath: string): number {
  let total = 0;
  for (const suffix of ["", "-wal"] as const) {
    const candidate = `${basePath}${suffix}`;
    if (!existsSync(candidate)) continue;
    try {
      total += statSync(candidate).size;
    } catch {
      // Ignore transient unlink race
    }
  }
  return total;
}

function unlinkSqliteFiles(basePath: string): void {
  for (const suffix of ["", "-wal", "-shm"] as const) {
    try {
      rmSync(`${basePath}${suffix}`, { force: true });
    } catch {
      // Best effort on already-unlinked sidecars
    }
  }
}

function generateMonotonicEpoch(): string {
  // 12-hex ms timestamp prefix + 4-hex random suffix = 16 lowercase hex chars, lexicographically monotonic.
  return `${Date.now().toString(16).padStart(12, "0").slice(-12)}${randomBytes(2).toString("hex")}`;
}

function formatChunkId(epoch: string, index: number): string {
  return `gateway-cache-${epoch}-${String(index).padStart(6, "0")}`;
}

function toPayloadBuffer(payload: HotCacheEventInput["payload"]): Buffer {
  if (Buffer.isBuffer(payload)) return payload;
  if (payload instanceof Uint8Array) return Buffer.from(payload);
  if (typeof payload === "string") return Buffer.from(payload, "utf8");
  return Buffer.from(JSON.stringify(payload), "utf8");
}

/**
 * Single-writer 1 GiB rotated Hot Cache SQLite store (64 MiB x 16 WAL chunks).
 *
 * - Enforces 0o700 directory and 0o600 chunk (+WAL/SHM) permissions, failing closed on symlinks.
 * - Acquires a kernel-released SQLite exclusive writer lock so only one writer owns a directory.
 * - Emits synchronous "append" notifications on EventEmitter for <1 ms zero-poll consumer wake.
 * - Exposes strict SQLITE_OPEN_READONLY consumer handles that cannot mutate any chunk.
 * - Prunes closed chunks in O(1) via fs.unlink(), recording explicit "rolled_off" gap markers
 *   for lapped consumers without ever stalling ingest or exceeding the chunk cap.
 */
export class HotCacheStore extends EventEmitter {
  readonly epoch: string;
  readonly rootDir: string | null;
  readonly inMemory: boolean;
  readonly maxChunkBytes: number;
  readonly maxChunks: number;

  private readonly cursorStore: HotCacheCursorStore;
  private readonly nowMs: () => number;
  private readonly chunks: ChunkMeta[] = [];
  private readonly consumers = new Map<string, RegisteredConsumer>();
  private readonly persistedCursorFloors = new Map<string, number>();
  private readonly readOnlyHandles = new Map<string, Set<DatabaseSync>>();
  private readonly verifiedWin32ChunkFingerprints = new Map<string, string>();
  private readonly memoryBatchJournal = new Map<string, HotCacheInFlightBatch>();
  private readonly pendingFailedCursors = new Map<string, HotCacheCursor>();
  private persistedCursorsHydrated = false;
  private pruningPaused = false;
  private persistenceChain: Promise<void> = Promise.resolve();
  private lastPersistenceError: unknown = null;

  private journalDb: DatabaseSync | null = null;
  private activeDb: DatabaseSync | null = null;
  private insertStmt: StatementSync | null = null;
  private lastSeq = 0;
  private nextChunkIndex = 1;
  private closed = false;

  constructor(options: HotCacheStoreOptions = {}) {
    super();
    this.setMaxListeners(64);
    this.inMemory = Boolean(options.inMemory);
    this.maxChunkBytes = options.maxChunkBytes ?? DEFAULT_MAX_CHUNK_BYTES;
    this.maxChunks = options.maxChunks ?? DEFAULT_MAX_CHUNKS;
    this.cursorStore = options.cursorStore ?? new InMemoryHotCacheCursorRepo();
    this.nowMs = options.nowMs ?? Date.now;

    if (
      !Number.isSafeInteger(this.maxChunkBytes)
      || this.maxChunkBytes < 1024
      || !Number.isSafeInteger(this.maxChunks)
      || this.maxChunks < MIN_HOTCACHE_CHUNKS
      || this.maxChunks > 256
      || this.maxChunkBytes * this.maxChunks > MAX_HOTCACHE_TOTAL_BYTES
    ) {
      throw new RecordingError("recording_hotcache_configuration_invalid");
    }

    if (this.inMemory) {
      this.rootDir = null;
      this.epoch = generateMonotonicEpoch();
      const chunkId = formatChunkId(this.epoch, 1);
      const db = new DatabaseSync(":memory:");
      db.exec(`
        CREATE TABLE events (
          seq           INTEGER PRIMARY KEY,
          lane_key      TEXT NOT NULL,
          event_kind    TEXT NOT NULL,
          invocation_id TEXT NOT NULL,
          created_ms    INTEGER NOT NULL,
          payload       BLOB NOT NULL
        );
        CREATE INDEX idx_events_lane_seq ON events(lane_key, seq);
      `);
      this.activeDb = db;
      this.insertStmt = db.prepare(
        "INSERT INTO events (seq, lane_key, event_kind, invocation_id, created_ms, payload) VALUES (?, ?, ?, ?, ?, ?)",
      );
      this.chunks.push({
        chunkId,
        index: 1,
        path: ":memory:",
        closed: false,
        minSeq: 0,
        maxSeq: 0,
        rowCount: 0,
        minMs: 0,
        maxMs: 0,
        approxBytes: 0,
      });
      this.nextChunkIndex = 2;
      return;
    }

    if (!options.rootDir) {
      throw new RecordingError("recording_hotcache_configuration_invalid");
    }
    this.rootDir = options.rootDir;
    const win32BatchedStartup = process.platform === "win32";
    let createdRootDir = false;
    if (win32BatchedStartup) {
      if (!isAbsolute(this.rootDir) || resolve(this.rootDir) !== this.rootDir) {
        throw new RecordingError("recording_hotcache_configuration_invalid");
      }
      if (!existsSync(this.rootDir)) {
        // Call 1 (fresh start): verify deepest existing ancestor before creating rootDir.
        let ancestor = dirname(this.rootDir);
        while (ancestor !== dirname(ancestor) && !existsSync(ancestor)) {
          ancestor = dirname(ancestor);
        }
        const ancestorVerdict = verifyWin32PathSecurity(ancestor, { isDir: true, privateLeaf: false });
        if (!ancestorVerdict.ok) {
          throwHotCacheWin32Refusal(ancestorVerdict);
        }
        mkdirSync(this.rootDir, { recursive: true, mode: 0o700 });
        createdRootDir = true;
      } else {
        // Call 1 (existing root): verify rootDir + all existing SQLite files in a single call before opening DBs.
        let rootInfo;
        try {
          rootInfo = lstatSync(this.rootDir);
        } catch {
          throw new RecordingError("recording_hotcache_permissions_invalid");
        }
        if (rootInfo.isSymbolicLink() || !rootInfo.isDirectory()) {
          throw new RecordingError("recording_hotcache_permissions_invalid");
        }
        const existingTargets: Win32PathTarget[] = [
          { path: this.rootDir, isDir: true, privateLeaf: true },
        ];
        const journalPath = join(this.rootDir, STREAM_JOURNAL_FILENAME);
        for (const p of collectSqliteCandidateFiles(journalPath)) {
          existingTargets.push({ path: p, isDir: false, privateLeaf: true });
        }
        for (const name of readdirSync(this.rootDir)) {
          if (!CHUNK_FILENAME_RE.test(name)) continue;
          const fullPath = join(this.rootDir, name);
          for (const p of collectSqliteCandidateFiles(fullPath)) {
            existingTargets.push({ path: p, isDir: false, privateLeaf: true });
          }
        }
        const verdict = verifyWin32BatchSecurity(this.rootDir, existingTargets);
        if (!verdict.ok) {
          throwHotCacheWin32Refusal(verdict);
        }
      }
    } else {
      ensurePrivateDir(this.rootDir);
    }

    try {
      this.openExclusiveJournalDb(win32BatchedStartup);
      const recovered = this.recoverExistingChunks(win32BatchedStartup);
      if (recovered) {
        this.epoch = recovered.epoch;
        this.chunks.push(...recovered.chunks);
        this.lastSeq = recovered.lastSeq;
        this.nextChunkIndex = recovered.nextChunkIndex;
        const active = this.chunks[this.chunks.length - 1]!;
        active.closed = false;
        this.openActiveChunkWriter(active.path, false, win32BatchedStartup);
      } else {
        this.epoch = generateMonotonicEpoch();
        this.openNewActiveChunk(win32BatchedStartup);
      }
      if (win32BatchedStartup) {
        // Call 2: protect + verify newly created rootDir and all active SQLite files in one PowerShell call.
        const journalPath = join(this.rootDir, STREAM_JOURNAL_FILENAME);
        const active = this.chunks[this.chunks.length - 1]!;
        const protectEntries: Win32ProtectEntry[] = [];
        const verifyTargets: Win32PathTarget[] = [];
        if (createdRootDir) {
          protectEntries.push({ path: this.rootDir, isDir: true });
          verifyTargets.push({ path: this.rootDir, isDir: true, privateLeaf: true });
        }
        const sqliteFiles = [
          ...collectSqliteCandidateFiles(journalPath),
          ...collectSqliteCandidateFiles(active.path),
        ];
        for (const filePath of sqliteFiles) {
          protectEntries.push({ path: filePath, isDir: false });
          verifyTargets.push({ path: filePath, isDir: false, privateLeaf: true });
        }
        const verdict = protectAndVerifyWin32Paths(protectEntries, verifyTargets);
        if (!verdict.ok) {
          throwHotCacheWin32Refusal(verdict);
        }
      }
    } catch (error) {
      this.closeSync();
      throw error;
    }
  }

  get currentSeq(): number {
    return this.lastSeq;
  }

  get isClosed(): boolean {
    return this.closed;
  }

  listChunks(): ReadonlyArray<Readonly<ChunkMeta>> {
    return this.chunks.map(c => ({ ...c }));
  }

  get activeChunkId(): string {
    return this.chunks[this.chunks.length - 1]!.chunkId;
  }

  private openExclusiveJournalDb(deferWin32Acl = false): void {
    const journalPath = join(this.rootDir!, STREAM_JOURNAL_FILENAME);
    if (!existsSync(journalPath)) {
      createPrivateEmptyFile(journalPath, deferWin32Acl);
    } else if (!deferWin32Acl) {
      assertPrivateFile(journalPath);
    }
    let db: DatabaseSync | null = null;
    try {
      db = new DatabaseSync(journalPath, { timeout: 0 });
      db.exec(`
        PRAGMA busy_timeout = 0;
        PRAGMA locking_mode = EXCLUSIVE;
        PRAGMA journal_mode = WAL;
        PRAGMA synchronous = FULL;
        BEGIN IMMEDIATE;
        CREATE TABLE IF NOT EXISTS gateway_hotcache_pending_gaps (
          consumer_id  TEXT NOT NULL,
          epoch        TEXT NOT NULL,
          from_seq     INTEGER NOT NULL,
          to_seq       INTEGER NOT NULL,
          missed_count INTEGER NOT NULL,
          from_ms      INTEGER NOT NULL,
          to_ms        INTEGER NOT NULL,
          reason       TEXT NOT NULL,
          floor_chunk  TEXT NOT NULL,
          updated_ms   INTEGER NOT NULL,
          PRIMARY KEY (consumer_id, epoch, from_seq, to_seq)
        );
        CREATE TABLE IF NOT EXISTS gateway_hotcache_batch_journal (
          consumer_id  TEXT NOT NULL,
          lane_key     TEXT NOT NULL,
          first_seq    INTEGER NOT NULL,
          last_seq     INTEGER NOT NULL,
          epoch        TEXT NOT NULL,
          chunk_id     TEXT NOT NULL,
          seqs_json    TEXT NOT NULL,
          checkpoint   TEXT NOT NULL,
          status       TEXT NOT NULL,
          created_ms   INTEGER NOT NULL,
          PRIMARY KEY (consumer_id, lane_key, first_seq)
        );
        COMMIT;
      `);
      if (!deferWin32Acl) {
        enforcePrivateSqliteFiles(journalPath);
      }
      this.journalDb = db;
    } catch (error) {
      try { db?.exec("ROLLBACK;"); } catch { /* ignore */ }
      try { db?.close(); } catch { /* ignore */ }
      if (error instanceof RecordingError) throw error;
      throw new RecordingError("recording_hotcache_writer_locked", 503);
    }
  }

  /** Durably record an in-flight batch boundary (frozen seqs + checkpoint) before sending to downstream worker. */
  recordInFlightBatch(entry: HotCacheInFlightBatch): void {
    if (this.closed) return;
    if (this.inMemory || !this.journalDb) {
      this.memoryBatchJournal.set(`${entry.consumerId}\0${entry.laneKey}\0${entry.firstSeq}`, {
        ...entry,
        seqs: [...entry.seqs],
      });
      return;
    }
    this.journalDb.prepare(`
      INSERT OR REPLACE INTO gateway_hotcache_batch_journal
        (consumer_id, lane_key, first_seq, last_seq, epoch, chunk_id, seqs_json, checkpoint, status, created_ms)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `).run(
      entry.consumerId,
      entry.laneKey,
      entry.firstSeq,
      entry.lastSeq,
      entry.epoch,
      entry.chunkId,
      JSON.stringify(entry.seqs),
      entry.checkpoint,
      entry.status,
      entry.createdMs,
    );
  }

  /** Mark a journaled batch as authoritatively settled (retained until durable cursor advances past lastSeq). */
  markBatchSettled(consumerId: string, laneKey: string, firstSeq: number): void {
    if (this.closed) return;
    if (this.inMemory || !this.journalDb) {
      const key = `${consumerId}\0${laneKey}\0${firstSeq}`;
      const existing = this.memoryBatchJournal.get(key);
      if (existing) existing.status = "settled";
      return;
    }
    this.journalDb.prepare(`
      UPDATE gateway_hotcache_batch_journal
      SET status = 'settled'
      WHERE consumer_id = ? AND lane_key = ? AND first_seq = ?
    `).run(consumerId, laneKey, firstSeq);
  }

  /**
   * Explicitly dispose of a chunk-straddling frozen batch whose prefix was evicted under hard cap:
   * preserves original journal identity/checkpoint untouched while marking status = 'evicted_partial'
   * and durably recording an explicit 'partial_batch_rolled_off' gap (without skipping interleaved
   * healthy lanes).
   */
  markBatchEvictedPartial(
    consumerId: string,
    laneKey: string,
    firstSeq: number,
    gap: { fromSeq: number; toSeq: number; missedCount: number; chunkId: string },
  ): void {
    if (this.closed) return;
    const now = this.nowMs();
    const gapInput: Omit<HotCacheGap, "id"> = {
      consumerId,
      fromSeq: gap.fromSeq,
      toSeq: gap.toSeq,
      missedCount: gap.missedCount,
      fromMs: now,
      toMs: now,
      reason: "partial_batch_rolled_off",
    };
    if (this.inMemory || !this.journalDb) {
      const key = `${consumerId}\0${laneKey}\0${firstSeq}`;
      const existing = this.memoryBatchJournal.get(key);
      if (existing) existing.status = "evicted_partial";
    } else {
      this.journalDb.exec("BEGIN IMMEDIATE;");
      try {
        this.journalDb.prepare(`
          UPDATE gateway_hotcache_batch_journal
          SET status = 'evicted_partial'
          WHERE consumer_id = ? AND lane_key = ? AND first_seq = ?
        `).run(consumerId, laneKey, firstSeq);
        this.journalDb.prepare(`
          INSERT OR IGNORE INTO gateway_hotcache_pending_gaps
            (consumer_id, epoch, from_seq, to_seq, missed_count, from_ms, to_ms, reason, floor_chunk, updated_ms)
          VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        `).run(
          consumerId,
          this.epoch,
          gapInput.fromSeq,
          gapInput.toSeq,
          gapInput.missedCount,
          gapInput.fromMs,
          gapInput.toMs,
          gapInput.reason,
          gap.chunkId,
          now,
        );
        this.journalDb.exec("COMMIT;");
      } catch (error) {
        try { this.journalDb.exec("ROLLBACK;"); } catch { /* ignore */ }
        throw error;
      }
    }
    const consumer = this.consumers.get(consumerId);
    const provisionalGap: HotCacheGap = { id: 0, ...gapInput };
    if (consumer) {
      consumer.gapCount++;
      consumer.degraded = true;
      consumer.lastGap = provisionalGap;
    }
    this.emit("gap", provisionalGap);
    if (!this.inMemory && this.journalDb) {
      this.enqueueBackgroundPersistence(() => this.mirrorPendingGaps(consumerId));
    } else {
      this.enqueueBackgroundPersistence(() => this.cursorStore.recordGap(gapInput));
    }
  }

  /** List all inflight/settled/evicted_partial journaled batches for a consumer in this epoch (ordered by first_seq ASC). */
  listBatchJournal(consumerId: string): HotCacheInFlightBatch[] {
    if (this.closed) return [];
    if (this.inMemory || !this.journalDb) {
      return [...this.memoryBatchJournal.values()]
        .filter(e => e.consumerId === consumerId && e.epoch === this.epoch)
        .sort((a, b) => a.firstSeq - b.firstSeq)
        .map(e => ({ ...e, seqs: [...e.seqs] }));
    }
    const rows = this.journalDb.prepare(`
      SELECT consumer_id, lane_key, first_seq, last_seq, epoch, chunk_id, seqs_json, checkpoint, status, created_ms
      FROM gateway_hotcache_batch_journal
      WHERE consumer_id = ? AND epoch = ?
      ORDER BY first_seq ASC
    `).all(consumerId, this.epoch) as Array<Record<string, unknown>>;
    return rows.map(row => {
      const rawStatus = String(row.status);
      const status: HotCacheInFlightBatch["status"] = rawStatus === "settled"
        ? "settled"
        : rawStatus === "evicted_partial"
          ? "evicted_partial"
          : "inflight";
      return {
        consumerId: String(row.consumer_id),
        laneKey: String(row.lane_key),
        firstSeq: Number(row.first_seq),
        lastSeq: Number(row.last_seq),
        epoch: String(row.epoch),
        chunkId: String(row.chunk_id),
        seqs: JSON.parse(String(row.seqs_json)) as number[],
        checkpoint: String(row.checkpoint),
        status,
        createdMs: Number(row.created_ms),
      };
    });
  }

  /** Remove batch journal entries fully covered by a durably persisted consumer cursor. */
  pruneBatchJournalThrough(consumerId: string, throughSeq: number): void {
    if (this.closed || throughSeq <= 0) return;
    if (this.inMemory || !this.journalDb) {
      for (const [key, entry] of this.memoryBatchJournal) {
        if (entry.consumerId === consumerId && entry.lastSeq <= throughSeq) {
          this.memoryBatchJournal.delete(key);
        }
      }
      return;
    }
    this.journalDb.prepare(`
      DELETE FROM gateway_hotcache_batch_journal
      WHERE consumer_id = ? AND last_seq <= ?
    `).run(consumerId, throughSeq);
  }

  private recoverExistingChunks(skipWin32FileCheck = false): {
    epoch: string;
    chunks: ChunkMeta[];
    lastSeq: number;
    nextChunkIndex: number;
  } | null {
    const entries = readdirSync(this.rootDir!);
    const byEpoch = new Map<string, Array<{ index: number; chunkId: string; path: string }>>();
    for (const name of entries) {
      const match = CHUNK_FILENAME_RE.exec(name);
      if (!match) continue;
      const epoch = match[1]!;
      const index = Number(match[2]!);
      const fullPath = join(this.rootDir!, name);
      if (!skipWin32FileCheck) {
        assertPrivateFile(fullPath);
        for (const suffix of ["-wal", "-shm"] as const) {
          if (existsSync(`${fullPath}${suffix}`)) {
            assertPrivateFile(`${fullPath}${suffix}`);
          }
        }
      }
      const list = byEpoch.get(epoch) ?? [];
      list.push({ index, chunkId: formatChunkId(epoch, index), path: fullPath });
      byEpoch.set(epoch, list);
    }
    if (byEpoch.size === 0) return null;

    // Pick the epoch with the highest max seq (tie-break by highest chunk index).
    let best: { epoch: string; chunks: ChunkMeta[]; lastSeq: number; nextChunkIndex: number } | null = null;
    for (const [epoch, rawList] of byEpoch) {
      rawList.sort((a, b) => a.index - b.index);
      const metas: ChunkMeta[] = [];
      let epochMaxSeq = 0;
      for (const item of rawList) {
        // Recover cleanly from a crash between 0600 file pre-creation and initial DDL (0 bytes = zero rows).
        if (statSync(item.path).size === 0 && !existsSync(`${item.path}-wal`)) {
          unlinkSqliteFiles(item.path);
          continue;
        }
        const ro = new DatabaseSync(item.path, { readOnly: true, timeout: 5000 });
        try {
          const row = ro.prepare(
            "SELECT MIN(seq) AS min_seq, MAX(seq) AS max_seq, COUNT(*) AS cnt, MIN(created_ms) AS min_ms, MAX(created_ms) AS max_ms FROM events",
          ).get() as Record<string, unknown> | undefined;
          const rowCount = Number(row?.cnt ?? 0);
          const minSeq = rowCount > 0 ? Number(row?.min_seq ?? 0) : 0;
          const maxSeq = rowCount > 0 ? Number(row?.max_seq ?? 0) : 0;
          const minMs = rowCount > 0 ? Number(row?.min_ms ?? 0) : 0;
          const maxMs = rowCount > 0 ? Number(row?.max_ms ?? 0) : 0;
          if (maxSeq > epochMaxSeq) epochMaxSeq = maxSeq;
          metas.push({
            chunkId: item.chunkId,
            index: item.index,
            path: item.path,
            closed: true,
            minSeq,
            maxSeq,
            rowCount,
            minMs,
            maxMs,
            approxBytes: chunkDiskBytes(item.path),
          });
        } finally {
          ro.close();
        }
      }
      if (metas.length === 0) continue;
      const candidate = {
        epoch,
        chunks: metas,
        lastSeq: epochMaxSeq,
        nextChunkIndex: (metas[metas.length - 1]?.index ?? 0) + 1,
      };
      if (!best || candidate.lastSeq > best.lastSeq
        || (candidate.lastSeq === best.lastSeq && candidate.nextChunkIndex > best.nextChunkIndex)) {
        best = candidate;
      }
    }
    return best;
  }

  private openActiveChunkWriter(chunkPath: string, createSchema: boolean, deferWin32Acl = false): void {
    const db = new DatabaseSync(chunkPath, { timeout: 5000 });
    try {
      db.exec(`
        PRAGMA busy_timeout = 5000;
        PRAGMA journal_mode = WAL;
        PRAGMA synchronous = NORMAL;
        PRAGMA cache_size = -4096;
      `);
      if (createSchema) {
        db.exec(`
          CREATE TABLE IF NOT EXISTS events (
            seq           INTEGER PRIMARY KEY,
            lane_key      TEXT NOT NULL,
            event_kind    TEXT NOT NULL,
            invocation_id TEXT NOT NULL,
            created_ms    INTEGER NOT NULL,
            payload       BLOB NOT NULL
          );
          CREATE INDEX IF NOT EXISTS idx_events_lane_seq ON events(lane_key, seq);
        `);
      }
      if (!deferWin32Acl) {
        enforcePrivateSqliteFiles(chunkPath);
      }
      this.activeDb = db;
      this.insertStmt = db.prepare(
        "INSERT INTO events (seq, lane_key, event_kind, invocation_id, created_ms, payload) VALUES (?, ?, ?, ?, ?, ?)",
      );
    } catch (error) {
      try { db.close(); } catch { /* ignore */ }
      throw error;
    }
  }

  private openNewActiveChunk(deferWin32Acl = false): ChunkMeta {
    const index = this.nextChunkIndex++;
    const chunkId = formatChunkId(this.epoch, index);
    const chunkPath = join(this.rootDir!, `${chunkId}.sqlite`);
    createPrivateEmptyFile(chunkPath, deferWin32Acl || process.platform === "win32");
    this.openActiveChunkWriter(chunkPath, true, deferWin32Acl);
    const meta: ChunkMeta = {
      chunkId,
      index,
      path: chunkPath,
      closed: false,
      minSeq: 0,
      maxSeq: 0,
      rowCount: 0,
      minMs: 0,
      maxMs: 0,
      approxBytes: chunkDiskBytes(chunkPath),
    };
    this.chunks.push(meta);
    return meta;
  }

  private sealActiveChunk(): void {
    const active = this.chunks[this.chunks.length - 1];
    if (!active || this.inMemory) return;
    if (this.activeDb) {
      try {
        this.activeDb.exec("PRAGMA wal_checkpoint(TRUNCATE);");
      } catch {
        // Proceed with close even if a reader is briefly active
      }
      this.insertStmt = null;
      this.activeDb.close();
      this.activeDb = null;
    }
    enforcePrivateSqliteFiles(active.path);
    active.closed = true;
    active.approxBytes = chunkDiskBytes(active.path);
  }

  private rotateChunkSync(): void {
    if (this.inMemory) return;
    this.sealActiveChunk();
    this.openNewActiveChunk();
    this.pruneChunksSync();
  }

  /**
   * Append one raw event synchronously to the active WAL chunk and fire a <1 ms EventEmitter wake.
   * Never blocks on PACT, gateway.db, or downstream consumers.
   */
  append(input: HotCacheEventInput): HotCacheAppendNotice {
    if (this.closed || !this.activeDb || !this.insertStmt) {
      throw new RecordingError("recording_hotcache_closed");
    }
    const payload = toPayloadBuffer(input.payload);
    const createdMs = input.createdMs ?? this.nowMs();

    let active = this.chunks[this.chunks.length - 1]!;
    if (!this.inMemory && active.rowCount > 0) {
      const projected = active.approxBytes + payload.length + 128;
      if (projected >= this.maxChunkBytes) {
        // Confirm exact on-disk size before rotating so small payloads don't prematurely rotate
        // while large bursts rotate promptly at the 64 MiB boundary.
        active.approxBytes = Math.max(active.approxBytes, chunkDiskBytes(active.path));
        if (active.approxBytes + payload.length + 128 >= this.maxChunkBytes) {
          this.rotateChunkSync();
          active = this.chunks[this.chunks.length - 1]!;
        }
      }
    }

    const seq = ++this.lastSeq;
    this.insertStmt.run(seq, input.laneKey, input.eventKind, input.invocationId, createdMs, payload);

    // Ensure WAL/SHM created on first write inherit strict 0600 permissions.
    if (!this.inMemory && active.rowCount === 0) {
      enforcePrivateSqliteFiles(active.path);
    }

    if (active.rowCount === 0) {
      active.minSeq = seq;
      active.minMs = createdMs;
    }
    active.maxSeq = seq;
    active.maxMs = createdMs;
    active.rowCount++;
    active.approxBytes += payload.length + 96;

    const notice: HotCacheAppendNotice = {
      epoch: this.epoch,
      chunkId: active.chunkId,
      seq,
      laneKey: input.laneKey,
      eventKind: input.eventKind,
      invocationId: input.invocationId,
      createdMs,
    };
    this.emit("append", notice);
    return notice;
  }

  /**
   * Hydrate all persisted same-epoch consumer cursor floors from cursorStore so no fast
   * consumer can prune closed chunks needed by slower persisted consumers before they register.
   */
  async hydratePersistedCursors(): Promise<void> {
    if (this.closed) return;
    await this.mirrorPendingGaps();
    const cursors = await this.cursorStore.listCursors();
    for (const cursor of cursors) {
      if (cursor.epoch !== this.epoch) continue;
      if (this.consumers.has(cursor.consumerId)) continue;
      const existing = this.persistedCursorFloors.get(cursor.consumerId);
      if (existing === undefined || cursor.lastSeq > existing) {
        this.persistedCursorFloors.set(cursor.consumerId, cursor.lastSeq);
      }
    }
    this.persistedCursorsHydrated = true;
  }

  /**
   * Pause or resume passed-chunk pruning (used as a startup bootstrap barrier until all
   * Gateway consumers have registered). Hard-cap 1 GiB eviction remains active.
   */
  setPruningPaused(paused: boolean): void {
    this.pruningPaused = paused;
    if (!paused && !this.closed) {
      this.prunePassedChunksSync();
    }
  }

  /**
   * Register a consumer and restore its durable cursor (first hydrating all same-epoch
   * persisted cursor floors and replaying any crash-surviving pending gaps from the local WAL
   * journal into cursorStore before checking chunk bounds).
   */
  async registerConsumer(spec: HotCacheConsumerSpec): Promise<HotCacheConsumerHealth> {
    if (this.closed) throw new RecordingError("recording_hotcache_closed");
    if (!SAFE_CONSUMER_ID_RE.test(spec.id)) {
      throw new RecordingError("recording_hotcache_configuration_invalid");
    }
    const existing = this.consumers.get(spec.id);
    if (existing) return this.consumerHealth(spec.id)!;

    if (!this.persistedCursorsHydrated) {
      await this.hydratePersistedCursors();
    } else {
      // Replay any crash-surviving hard-cap gap/floor entries journaled before unlink.
      await this.mirrorPendingGaps(spec.id);
    }

    const persisted = await this.cursorStore.getCursor(spec.id);
    const gapSummary = await this.cursorStore.getGapSummary(spec.id);
    const oldestNonEmpty = this.chunks.find(c => c.rowCount > 0);

    let lastSeq = 0;
    let chunkId = this.activeChunkId;
    let gapCount = gapSummary.gapCount;
    let lastGap = gapSummary.lastGap;
    let degraded = gapCount > 0;

    if (persisted && persisted.epoch === this.epoch) {
      lastSeq = persisted.lastSeq;
      chunkId = persisted.chunkId;
      if (oldestNonEmpty && lastSeq < oldestNonEmpty.minSeq - 1) {
        const gap: Omit<HotCacheGap, "id"> = {
          consumerId: spec.id,
          fromSeq: lastSeq + 1,
          toSeq: oldestNonEmpty.minSeq - 1,
          missedCount: (oldestNonEmpty.minSeq - 1) - lastSeq,
          fromMs: persisted.updatedMs,
          toMs: oldestNonEmpty.minMs,
          reason: "rolled_off",
        };
        const recorded = await this.cursorStore.recordGap(gap);
        gapCount++;
        lastGap = recorded;
        degraded = true;
        lastSeq = oldestNonEmpty.minSeq - 1;
        chunkId = oldestNonEmpty.chunkId;
        await this.cursorStore.upsertCursor({
          consumerId: spec.id,
          epoch: this.epoch,
          chunkId,
          lastSeq,
          updatedMs: this.nowMs(),
        });
        this.emit("gap", recorded);
      }
    } else if (oldestNonEmpty && persisted && persisted.epoch !== this.epoch) {
      // Fresh hotcache epoch after clean wipe: reset floor to start of new epoch cleanly.
      lastSeq = 0;
      chunkId = oldestNonEmpty.chunkId;
      await this.cursorStore.upsertCursor({
        consumerId: spec.id,
        epoch: this.epoch,
        chunkId,
        lastSeq,
        updatedMs: this.nowMs(),
      });
    }

    this.persistedCursorFloors.delete(spec.id);
    this.consumers.set(spec.id, {
      spec,
      lastSeq,
      durableSeq: lastSeq,
      chunkId,
      gapCount,
      lastGap,
      degraded,
    });
    return this.consumerHealth(spec.id)!;
  }

  /**
   * Unregister a consumer from live tracking. When `retainPersistedFloor` is true (e.g. a failed
   * or unflushed shared-cache PACT stop), retains its durableSeq in persistedCursorFloors so
   * sibling consumers advancing cannot prune its uncommitted closed chunks before recovery/restart.
   */
  unregisterConsumer(
    consumerId: string,
    options: { retainPersistedFloor?: boolean } = {},
  ): void {
    const existing = this.consumers.get(consumerId);
    this.consumers.delete(consumerId);
    if (options.retainPersistedFloor && existing) {
      this.persistedCursorFloors.set(consumerId, existing.durableSeq);
    } else {
      this.persistedCursorFloors.delete(consumerId);
    }
  }

  consumerHealth(consumerId: string): HotCacheConsumerHealth | null {
    const consumer = this.consumers.get(consumerId);
    if (!consumer) return null;
    return {
      consumerId,
      blocking: consumer.spec.blocking,
      epoch: this.epoch,
      chunkId: consumer.chunkId,
      lastSeq: consumer.lastSeq,
      lag: Math.max(0, this.lastSeq - consumer.lastSeq),
      gapCount: consumer.gapCount,
      lastGap: consumer.lastGap ? { ...consumer.lastGap } : null,
      degraded: consumer.degraded,
    };
  }

  /**
   * Advance a consumer's durable cursor in cursorStore FIRST; only after durable commit
   * succeeds does this advance durableSeq, prune batch journal entries, and unlink passed chunks.
   */
  async advanceCursor(consumerId: string, chunkId: string, seq: number): Promise<void> {
    const consumer = this.consumers.get(consumerId);
    if (!consumer) return;
    if (seq <= consumer.durableSeq && !this.pendingFailedCursors.has(consumerId)) {
      return;
    }
    const record: HotCacheCursor = {
      consumerId,
      epoch: this.epoch,
      chunkId,
      lastSeq: Math.max(seq, consumer.lastSeq),
      updatedMs: this.nowMs(),
    };
    await this.runSerializedPersistence(async () => {
      try {
        await this.cursorStore.upsertCursor(record);
      } catch (error) {
        this.pendingFailedCursors.set(consumerId, record);
        this.lastPersistenceError = error;
        consumer.degraded = true;
        throw error;
      }
      this.pendingFailedCursors.delete(consumerId);
      if (record.lastSeq > consumer.durableSeq) {
        consumer.durableSeq = record.lastSeq;
        consumer.lastSeq = Math.max(consumer.lastSeq, record.lastSeq);
        consumer.chunkId = chunkId;
      }
      this.pruneBatchJournalThrough(consumerId, consumer.durableSeq);
      this.prunePassedChunksSync();
    });
  }

  private runSerializedPersistence<T>(op: () => Promise<T>): Promise<T> {
    const run = this.persistenceChain.then(op);
    // Keep the chain alive for subsequent callers without swallowing errors from `run`.
    this.persistenceChain = run.then(() => undefined, () => undefined);
    return run;
  }

  private enqueueBackgroundPersistence(op: () => Promise<unknown>): void {
    const run = this.persistenceChain.then(async () => {
      try {
        await op();
      } catch (error) {
        this.lastPersistenceError = error;
      }
    });
    this.persistenceChain = run;
  }

  /**
   * Mirror all crash-journaled pending gaps/floors from .journal.sqlite into cursorStore.
   * Rows are deleted from .journal.sqlite ONLY AFTER cursorStore confirms both gap and cursor.
   */
  private async mirrorPendingGaps(filterConsumerId?: string): Promise<void> {
    if (this.inMemory || !this.journalDb || this.closed) return;
    const rows = filterConsumerId
      ? (this.journalDb.prepare(`
          SELECT consumer_id, epoch, from_seq, to_seq, missed_count, from_ms, to_ms, reason, floor_chunk, updated_ms
          FROM gateway_hotcache_pending_gaps
          WHERE consumer_id = ?
          ORDER BY from_seq ASC
        `).all(filterConsumerId) as Array<Record<string, unknown>>)
      : (this.journalDb.prepare(`
          SELECT consumer_id, epoch, from_seq, to_seq, missed_count, from_ms, to_ms, reason, floor_chunk, updated_ms
          FROM gateway_hotcache_pending_gaps
          ORDER BY from_seq ASC
        `).all() as Array<Record<string, unknown>>);

    for (const row of rows) {
      const consumerId = String(row.consumer_id);
      const epoch = String(row.epoch);
      const fromSeq = Number(row.from_seq);
      const toSeq = Number(row.to_seq);
      const missedCount = Number(row.missed_count);
      const fromMs = Number(row.from_ms);
      const toMs = Number(row.to_ms);
      const reason = String(row.reason);
      const floorChunk = String(row.floor_chunk);
      const updatedMs = Number(row.updated_ms);

      const existingGaps = await this.cursorStore.listGaps(consumerId, 100);
      let savedGap = existingGaps.find(
        g => g.fromSeq === fromSeq && g.toSeq === toSeq && g.reason === reason,
      );
      if (!savedGap) {
        savedGap = await this.cursorStore.recordGap({
          consumerId,
          fromSeq,
          toSeq,
          missedCount,
          fromMs,
          toMs,
          reason,
        });
      }
      const isPartialBatchGap = reason === "partial_batch_rolled_off";
      if (!isPartialBatchGap) {
        const persisted = await this.cursorStore.getCursor(consumerId);
        const nextSeq = persisted && persisted.epoch === epoch
          ? Math.max(persisted.lastSeq, toSeq)
          : toSeq;
        await this.cursorStore.upsertCursor({
          consumerId,
          epoch,
          chunkId: floorChunk,
          lastSeq: nextSeq,
          updatedMs,
        });
        const consumer = this.consumers.get(consumerId);
        if (consumer && epoch === this.epoch) {
          consumer.durableSeq = Math.max(consumer.durableSeq, nextSeq);
          consumer.lastSeq = Math.max(consumer.lastSeq, nextSeq);
          consumer.lastGap = savedGap;
          consumer.degraded = true;
        }
      } else {
        const consumer = this.consumers.get(consumerId);
        if (consumer && epoch === this.epoch) {
          consumer.lastGap = savedGap;
          consumer.degraded = true;
        }
      }

      if (!this.closed && this.journalDb) {
        this.journalDb.prepare(`
          DELETE FROM gateway_hotcache_pending_gaps
          WHERE consumer_id = ? AND epoch = ? AND from_seq = ? AND to_seq = ? AND reason = ?
        `).run(consumerId, epoch, fromSeq, toSeq, reason);
      }
    }
  }

  /**
   * Flush all queued cursor/gap persistence operations and retry any previously failed
   * durable cursor/gap writes. Rejects if durable persistence cannot be acknowledged.
   */
  async flushPersistence(): Promise<void> {
    await this.runSerializedPersistence(async () => {
      // Retry any failed cursor updates first.
      for (const [consumerId, record] of [...this.pendingFailedCursors]) {
        try {
          await this.cursorStore.upsertCursor(record);
        } catch (error) {
          this.lastPersistenceError = error;
          throw error;
        }
        this.pendingFailedCursors.delete(consumerId);
        const consumer = this.consumers.get(consumerId);
        if (consumer && record.lastSeq > consumer.durableSeq) {
          consumer.durableSeq = record.lastSeq;
          consumer.lastSeq = Math.max(consumer.lastSeq, record.lastSeq);
          consumer.chunkId = record.chunkId;
        }
        this.pruneBatchJournalThrough(consumerId, record.lastSeq);
      }
      try {
        await this.mirrorPendingGaps();
      } catch (error) {
        this.lastPersistenceError = error;
        throw error;
      }
      this.lastPersistenceError = null;
      this.prunePassedChunksSync();
    });
  }

  /**
   * Open a strict SQLITE_OPEN_READONLY handle to a specific chunk for consumer reads.
   * Rejects any symlink or non-0o600 file and tracks the handle so chunk eviction closes it cleanly.
   */
  openReadOnlyChunk(chunkId: string): DatabaseSync {
    if (this.closed) throw new RecordingError("recording_hotcache_closed");
    const chunk = this.chunks.find(c => c.chunkId === chunkId);
    if (!chunk) throw new RecordingError("recording_hotcache_chunk_missing", 404);
    if (this.inMemory) {
      throw new RecordingError("recording_hotcache_readonly_unavailable");
    }
    if (process.platform === "win32") {
      let rootInfo;
      try { rootInfo = lstatSync(this.rootDir!, { bigint: true }); } catch {
        throw new RecordingError("recording_hotcache_permissions_invalid");
      }
      if (rootInfo.isSymbolicLink() || !rootInfo.isDirectory()) {
        throw new RecordingError("recording_hotcache_permissions_invalid");
      }
      const files = [chunk.path];
      for (const suffix of ["-wal", "-shm"] as const) {
        if (existsSync(`${chunk.path}${suffix}`)) files.push(`${chunk.path}${suffix}`);
      }
      const fingerprintParts = [`dir:${rootInfo.dev}:${rootInfo.ino}`];
      for (const filePath of files) {
        let info;
        try { info = lstatSync(filePath, { bigint: true }); } catch {
          throw new RecordingError("recording_hotcache_permissions_invalid");
        }
        if (info.isSymbolicLink() || !info.isFile() || info.nlink !== 1n) {
          throw new RecordingError("recording_hotcache_permissions_invalid");
        }
        fingerprintParts.push(`${filePath}:${info.dev}:${info.ino}`);
      }
      const fingerprint = fingerprintParts.join("|");
      if (this.verifiedWin32ChunkFingerprints.get(chunkId) !== fingerprint) {
        const verdict = verifyWin32BatchSecurity(this.rootDir!, [
          { path: this.rootDir!, isDir: true, privateLeaf: true },
          ...files.map((path) => ({ path, isDir: false, privateLeaf: true })),
        ]);
        if (!verdict.ok) {
          this.verifiedWin32ChunkFingerprints.delete(chunkId);
          throwHotCacheWin32Refusal(verdict);
        }
        this.verifiedWin32ChunkFingerprints.set(chunkId, fingerprint);
      }
    } else {
      assertPrivateDir(this.rootDir!);
      assertPrivateFile(chunk.path);
      for (const suffix of ["-wal", "-shm"] as const) {
        if (existsSync(`${chunk.path}${suffix}`)) {
          assertPrivateFile(`${chunk.path}${suffix}`);
        }
      }
    }
    const ro = new DatabaseSync(chunk.path, { readOnly: true, timeout: 5000 });
    ro.exec("PRAGMA query_only = ON; PRAGMA cache_size = -2048;");
    let handles = this.readOnlyHandles.get(chunkId);
    if (!handles) {
      handles = new Set();
      this.readOnlyHandles.set(chunkId, handles);
    }
    handles.add(ro);
    return ro;
  }

  closeReadOnlyChunk(chunkId: string, handle: DatabaseSync): void {
    const handles = this.readOnlyHandles.get(chunkId);
    handles?.delete(handle);
    if (handles && handles.size === 0) this.readOnlyHandles.delete(chunkId);
    try {
      handle.close();
    } catch {
      // Already closed
    }
  }

  private closeAllReadOnlyHandlesForChunk(chunkId: string): void {
    this.verifiedWin32ChunkFingerprints.delete(chunkId);
    const handles = this.readOnlyHandles.get(chunkId);
    if (!handles) return;
    this.readOnlyHandles.delete(chunkId);
    for (const handle of handles) {
      try {
        handle.close();
      } catch {
        // Ignore already-closed handles
      }
    }
  }

  /**
   * Read up to `limit` events strictly after `afterSeq` using read-only chunk handles
   * (enforcing single-writer / read-only consumer isolation on every disk chunk).
   */
  readAfter(options: {
    afterSeq: number;
    limit: number;
    laneKey?: string;
    laneFilter?: (laneKey: string) => boolean;
  }): HotCacheEventRow[] {
    if (this.closed) return [];
    const limit = Math.max(1, Math.min(2000, Math.trunc(options.limit)));
    const rows: HotCacheEventRow[] = [];

    if (this.inMemory) {
      if (!this.activeDb) return [];
      const active = this.chunks[0]!;
      const rawRows = options.laneKey
        ? this.activeDb.prepare(
            "SELECT seq, lane_key, event_kind, invocation_id, created_ms, payload FROM events WHERE lane_key = ? AND seq > ? ORDER BY seq ASC LIMIT ?",
          ).all(options.laneKey, options.afterSeq, limit)
        : this.activeDb.prepare(
            "SELECT seq, lane_key, event_kind, invocation_id, created_ms, payload FROM events WHERE seq > ? ORDER BY seq ASC LIMIT ?",
          ).all(options.afterSeq, limit);
      for (const raw of rawRows as Array<Record<string, unknown>>) {
        const laneKey = String(raw.lane_key);
        if (options.laneFilter && !options.laneFilter(laneKey)) continue;
        rows.push({
          epoch: this.epoch,
          chunkId: active.chunkId,
          seq: Number(raw.seq),
          laneKey,
          eventKind: String(raw.event_kind),
          invocationId: String(raw.invocation_id),
          createdMs: Number(raw.created_ms),
          payload: Buffer.from(raw.payload as Uint8Array),
        });
      }
      return rows;
    }

    for (const chunk of this.chunks) {
      if (rows.length >= limit) break;
      if (chunk.rowCount === 0 || chunk.maxSeq <= options.afterSeq) continue;
      const remaining = limit - rows.length;
      const ro = this.openReadOnlyChunk(chunk.chunkId);
      try {
        const rawRows = options.laneKey
          ? ro.prepare(
              "SELECT seq, lane_key, event_kind, invocation_id, created_ms, payload FROM events WHERE lane_key = ? AND seq > ? ORDER BY seq ASC LIMIT ?",
            ).all(options.laneKey, options.afterSeq, remaining)
          : ro.prepare(
              "SELECT seq, lane_key, event_kind, invocation_id, created_ms, payload FROM events WHERE seq > ? ORDER BY seq ASC LIMIT ?",
            ).all(options.afterSeq, remaining);
        for (const raw of rawRows as Array<Record<string, unknown>>) {
          const laneKey = String(raw.lane_key);
          if (options.laneFilter && !options.laneFilter(laneKey)) continue;
          rows.push({
            epoch: this.epoch,
            chunkId: chunk.chunkId,
            seq: Number(raw.seq),
            laneKey,
            eventKind: String(raw.event_kind),
            invocationId: String(raw.invocation_id),
            createdMs: Number(raw.created_ms),
            payload: Buffer.from(raw.payload as Uint8Array),
          });
        }
      } finally {
        this.closeReadOnlyChunk(chunk.chunkId, ro);
      }
    }
    return rows;
  }

  /**
   * Read exact events by (chunkId, seq) via strict read-only chunk handles.
   * Used by lane-batched consumers (e.g. PACT) so payloads stay in SQLite instead of RAM.
   */
  readRowsBySeq(refs: ReadonlyArray<{ chunkId: string; seq: number }>): Map<number, HotCacheEventRow> {
    const out = new Map<number, HotCacheEventRow>();
    if (this.closed || refs.length === 0) return out;
    if (this.inMemory) {
      if (!this.activeDb) return out;
      const active = this.chunks[0]!;
      const stmt = this.activeDb.prepare(
        "SELECT seq, lane_key, event_kind, invocation_id, created_ms, payload FROM events WHERE seq = ?",
      );
      for (const ref of refs) {
        const raw = stmt.get(ref.seq) as Record<string, unknown> | undefined;
        if (!raw) continue;
        out.set(ref.seq, {
          epoch: this.epoch,
          chunkId: active.chunkId,
          seq: Number(raw.seq),
          laneKey: String(raw.lane_key),
          eventKind: String(raw.event_kind),
          invocationId: String(raw.invocation_id),
          createdMs: Number(raw.created_ms),
          payload: Buffer.from(raw.payload as Uint8Array),
        });
      }
      return out;
    }

    const byChunk = new Map<string, number[]>();
    for (const ref of refs) {
      const list = byChunk.get(ref.chunkId) ?? [];
      list.push(ref.seq);
      byChunk.set(ref.chunkId, list);
    }
    for (const [chunkId, seqs] of byChunk) {
      const chunk = this.chunks.find(c => c.chunkId === chunkId);
      if (!chunk) continue;
      const ro = this.openReadOnlyChunk(chunkId);
      try {
        const stmt = ro.prepare(
          "SELECT seq, lane_key, event_kind, invocation_id, created_ms, payload FROM events WHERE seq = ?",
        );
        for (const seq of seqs) {
          const raw = stmt.get(seq) as Record<string, unknown> | undefined;
          if (!raw) continue;
          out.set(seq, {
            epoch: this.epoch,
            chunkId,
            seq: Number(raw.seq),
            laneKey: String(raw.lane_key),
            eventKind: String(raw.event_kind),
            invocationId: String(raw.invocation_id),
            createdMs: Number(raw.created_ms),
            payload: Buffer.from(raw.payload as Uint8Array),
          });
        }
      } finally {
        this.closeReadOnlyChunk(chunkId, ro);
      }
    }
    return out;
  }

  /**
   * Read exact events by seq across all surviving chunks via strict read-only chunk handles.
   * Used during R5 crash recovery to hydrate frozen batches that span chunk rotations or
   * sit beyond the initial working-set scan window.
   */
  readRowsBySeqAnyChunk(seqs: readonly number[]): Map<number, HotCacheEventRow> {
    const out = new Map<number, HotCacheEventRow>();
    if (this.closed || seqs.length === 0) return out;
    if (this.inMemory) {
      return this.readRowsBySeq(seqs.map(seq => ({ chunkId: this.activeChunkId, seq })));
    }
    const refs: Array<{ chunkId: string; seq: number }> = [];
    for (const seq of seqs) {
      for (const chunk of this.chunks) {
        if (chunk.rowCount > 0 && seq >= chunk.minSeq && seq <= chunk.maxSeq) {
          refs.push({ chunkId: chunk.chunkId, seq });
          break;
        }
      }
    }
    return this.readRowsBySeq(refs);
  }

  /**
   * Delete closed chunks already passed by EVERY registered live consumer's DURABLE cursor
   * AND every unregistered same-epoch persisted cursor floor (never unlinking before
   * cursorStore.upsertCursor has committed or while the startup bootstrap barrier is held).
   */
  private prunePassedChunksSync(): number {
    if (this.inMemory || this.pruningPaused || this.chunks.length <= 1) return 0;
    if (this.consumers.size === 0 && this.persistedCursorFloors.size === 0) return 0;
    let removed = 0;
    let minDurableCursor = Infinity;
    for (const consumer of this.consumers.values()) {
      if (consumer.durableSeq < minDurableCursor) minDurableCursor = consumer.durableSeq;
    }
    for (const persistedFloor of this.persistedCursorFloors.values()) {
      if (persistedFloor < minDurableCursor) minDurableCursor = persistedFloor;
    }
    while (this.chunks.length > 1) {
      const oldest = this.chunks[0]!;
      if (!oldest.closed) break;
      if (oldest.rowCount > 0 && oldest.maxSeq > minDurableCursor) break;
      this.chunks.shift();
      this.closeAllReadOnlyHandlesForChunk(oldest.chunkId);
      unlinkSqliteFiles(oldest.path);
      removed++;
    }
    return removed;
  }

  /**
   * O(1) chunk pruning:
   * 1) Delete any closed chunk already passed by ALL registered live consumers' DURABLE cursors.
   * 2) Enforce the hard maxChunks cap (default 16 = 1 GiB): synchronously journal explicit
   *    "rolled_off" gap + floor facts to .journal.sqlite (synchronous=FULL) BEFORE unlinking
   *    the evicted chunk, then asynchronously mirror into cursorStore (gateway.db).
   */
  pruneChunksSync(): number {
    if (this.inMemory || this.chunks.length <= 1) return 0;
    let removed = this.prunePassedChunksSync();
    let needsMirror = false;

    // 2. Hard cap enforcement (never exceed maxChunks; journal gap/floor BEFORE unlink).
    while (this.chunks.length > this.maxChunks) {
      const evicted = this.chunks[0]!;
      const floorChunk = this.chunks[1]!;
      const lapped: Array<{
        consumer?: RegisteredConsumer;
        persistedConsumerId?: string;
        gapInput: Omit<HotCacheGap, "id">;
        updatedMs: number;
      }> = [];

      if (evicted.rowCount > 0) {
        const now = this.nowMs();
        for (const consumer of this.consumers.values()) {
          // Use the conservative minimum of in-memory and durable cursor so an uncommitted
          // cursor write cannot hide a rolled-off range across a crash.
          const effectiveSeq = Math.min(consumer.lastSeq, consumer.durableSeq);
          if (effectiveSeq < evicted.maxSeq) {
            const fromSeq = Math.max(evicted.minSeq, effectiveSeq + 1);
            const toSeq = evicted.maxSeq;
            const missedCount = Math.max(0, toSeq - fromSeq + 1);
            lapped.push({
              consumer,
              updatedMs: now,
              gapInput: {
                consumerId: consumer.spec.id,
                fromSeq,
                toSeq,
                missedCount,
                fromMs: evicted.minMs,
                toMs: evicted.maxMs,
                reason: "rolled_off",
              },
            });
          }
        }
        for (const [consumerId, persistedFloor] of this.persistedCursorFloors) {
          if (this.consumers.has(consumerId)) continue;
          if (persistedFloor < evicted.maxSeq) {
            const fromSeq = Math.max(evicted.minSeq, persistedFloor + 1);
            const toSeq = evicted.maxSeq;
            const missedCount = Math.max(0, toSeq - fromSeq + 1);
            lapped.push({
              persistedConsumerId: consumerId,
              updatedMs: now,
              gapInput: {
                consumerId,
                fromSeq,
                toSeq,
                missedCount,
                fromMs: evicted.minMs,
                toMs: evicted.maxMs,
                reason: "rolled_off",
              },
            });
          }
        }
      }

      // STEP 1 (Crash-atomic BEFORE unlink): durably commit all lapped gaps + floor into .journal.sqlite,
      // and explicitly mark any chunk-straddling inflight frozen batches as 'evicted_partial' with a
      // dedicated 'partial_batch_rolled_off' gap (preserving their original seqs/checkpoint intact and
      // never advancing consumer.lastSeq past interleaved healthy lanes in the surviving chunk).
      const partialBatchGaps: Array<{
        consumer?: RegisteredConsumer;
        gapInput: Omit<HotCacheGap, "id">;
      }> = [];
      if (lapped.length > 0 && this.journalDb) {
        this.journalDb.exec("BEGIN IMMEDIATE;");
        try {
          const insertGap = this.journalDb.prepare(`
            INSERT OR IGNORE INTO gateway_hotcache_pending_gaps
              (consumer_id, epoch, from_seq, to_seq, missed_count, from_ms, to_ms, reason, floor_chunk, updated_ms)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
          `);
          const pruneBatch = this.journalDb.prepare(`
            DELETE FROM gateway_hotcache_batch_journal
            WHERE consumer_id = ? AND last_seq <= ?
          `);
          const findStraddling = this.journalDb.prepare(`
            SELECT lane_key, first_seq, last_seq, seqs_json
            FROM gateway_hotcache_batch_journal
            WHERE consumer_id = ? AND epoch = ? AND status = 'inflight' AND first_seq <= ? AND last_seq > ?
          `);
          const markPartial = this.journalDb.prepare(`
            UPDATE gateway_hotcache_batch_journal
            SET status = 'evicted_partial'
            WHERE consumer_id = ? AND lane_key = ? AND first_seq = ?
          `);
          for (const item of lapped) {
            insertGap.run(
              item.gapInput.consumerId,
              this.epoch,
              item.gapInput.fromSeq,
              item.gapInput.toSeq,
              item.gapInput.missedCount,
              item.gapInput.fromMs,
              item.gapInput.toMs,
              item.gapInput.reason,
              floorChunk.chunkId,
              item.updatedMs,
            );
            pruneBatch.run(item.gapInput.consumerId, item.gapInput.toSeq);

            const straddlingRows = findStraddling.all(
              item.gapInput.consumerId,
              this.epoch,
              item.gapInput.toSeq,
              item.gapInput.toSeq,
            ) as Array<Record<string, unknown>>;
            for (const row of straddlingRows) {
              const laneKey = String(row.lane_key);
              const firstSeq = Number(row.first_seq);
              const lastSeq = Number(row.last_seq);
              const seqs = JSON.parse(String(row.seqs_json)) as number[];
              markPartial.run(item.gapInput.consumerId, laneKey, firstSeq);
              const pGap: Omit<HotCacheGap, "id"> = {
                consumerId: item.gapInput.consumerId,
                fromSeq: firstSeq,
                toSeq: lastSeq,
                missedCount: seqs.length,
                fromMs: item.gapInput.fromMs,
                toMs: item.updatedMs,
                reason: "partial_batch_rolled_off",
              };
              insertGap.run(
                pGap.consumerId,
                this.epoch,
                pGap.fromSeq,
                pGap.toSeq,
                pGap.missedCount,
                pGap.fromMs,
                pGap.toMs,
                pGap.reason,
                floorChunk.chunkId,
                item.updatedMs,
              );
              partialBatchGaps.push({ consumer: item.consumer, gapInput: pGap });
            }
          }
          this.journalDb.exec("COMMIT;");
        } catch (error) {
          try { this.journalDb.exec("ROLLBACK;"); } catch { /* ignore */ }
          throw error;
        }
      }

      // STEP 2: Only after durable journal commit succeeds, drop chunk from list & unlink.
      this.chunks.shift();
      this.closeAllReadOnlyHandlesForChunk(evicted.chunkId);
      unlinkSqliteFiles(evicted.path);
      removed++;

      for (const item of lapped) {
        if (item.consumer) {
          item.consumer.lastSeq = Math.max(item.consumer.lastSeq, item.gapInput.toSeq);
          item.consumer.chunkId = floorChunk.chunkId;
          item.consumer.gapCount++;
          item.consumer.degraded = true;
          const provisionalGap: HotCacheGap = { id: 0, ...item.gapInput };
          item.consumer.lastGap = provisionalGap;
          this.emit("gap", provisionalGap);
        } else if (item.persistedConsumerId) {
          this.persistedCursorFloors.set(item.persistedConsumerId, item.gapInput.toSeq);
        }
        needsMirror = true;
      }
      for (const item of partialBatchGaps) {
        const provisionalGap: HotCacheGap = { id: 0, ...item.gapInput };
        if (item.consumer) {
          item.consumer.gapCount++;
          item.consumer.degraded = true;
          item.consumer.lastGap = provisionalGap;
        }
        this.emit("gap", provisionalGap);
        needsMirror = true;
      }
    }

    if (needsMirror) {
      this.enqueueBackgroundPersistence(() => this.mirrorPendingGaps());
    }
    return removed;
  }

  /** Force-rotate the active chunk (useful for shutdown checkpointing and tests). */
  forceRotate(): void {
    if (this.closed || this.inMemory) return;
    const active = this.chunks[this.chunks.length - 1];
    if (!active || active.rowCount === 0) return;
    this.rotateChunkSync();
  }

  private closeSync(): void {
    if (this.closed) return;
    this.closed = true;
    this.verifiedWin32ChunkFingerprints.clear();
    for (const chunkId of [...this.readOnlyHandles.keys()]) {
      this.closeAllReadOnlyHandlesForChunk(chunkId);
    }
    if (this.activeDb) {
      if (!this.inMemory) {
        try { this.activeDb.exec("PRAGMA wal_checkpoint(TRUNCATE);"); } catch { /* ignore */ }
      }
      this.insertStmt = null;
      try { this.activeDb.close(); } catch { /* ignore */ }
      this.activeDb = null;
    }
    if (this.journalDb) {
      try { this.journalDb.exec("PRAGMA wal_checkpoint(TRUNCATE);"); } catch { /* ignore */ }
      try { this.journalDb.close(); } catch { /* ignore */ }
      this.journalDb = null;
    }
  }

  /**
   * Simulate an abrupt process crash (SIGKILL) by closing handles immediately
   * WITHOUT flushing pending async gateway.db persistence.
   */
  closeForCrashSimulationSync(): void {
    this.closeSync();
  }

  async close(): Promise<void> {
    try {
      await this.flushPersistence();
    } finally {
      this.closeSync();
    }
  }
}

export interface HotCacheConsumerRunnerOptions {
  store: HotCacheStore;
  spec: HotCacheConsumerSpec;
  /** Process a batch of rows for this consumer. When batchByLane=true, all rows share one laneKey. */
  onBatch: (batch: {
    rows: HotCacheEventRow[];
    laneKey?: string;
    checkpoint: string;
  }) => Promise<void>;
  /** Group rows per lane and coalesce up to flushIntervalMs / maxBatchSize / maxBatchBytes / turn_end. Default: false (<1ms immediate). */
  batchByLane?: boolean;
  maxBatchSize?: number;
  maxBatchBytes?: number;
  flushIntervalMs?: number;
  shouldFlushImmediately?: (row: HotCacheEventRow) => boolean;
  /** Optional error callback when onBatch throws; consumer pauses with retryDelayMs without stalling other consumers. */
  onError?: (error: unknown, rows: HotCacheEventRow[]) => void;
  retryDelayMs?: number;
  now?: () => number;
}

/**
 * Unified non-blocking (`blocking: false`) cursor consumer driven by HotCacheStore's
 * zero-poll EventEmitter bell (<1 ms wakeup for outbound push/history/after_receipt,
 * or 500ms-1s / 250-event / turn_end lane-batched commits for PACT).
 */
export class HotCacheConsumerRunner {
  private readonly store: HotCacheStore;
  private readonly spec: HotCacheConsumerSpec;
  private readonly onBatch: HotCacheConsumerRunnerOptions["onBatch"];
  private readonly batchByLane: boolean;
  private readonly maxBatchSize: number;
  private readonly maxBatchBytes: number;
  private readonly flushIntervalMs: number;
  private readonly shouldFlushImmediately?: (row: HotCacheEventRow) => boolean;
  private readonly onError?: (error: unknown, rows: HotCacheEventRow[]) => void;
  private readonly retryDelayMs: number;
  private readonly now: () => number;

  private started = false;
  private stopped = false;
  private draining = 0;
  private pumping?: Promise<void>;
  private flushTimer?: ReturnType<typeof setTimeout>;
  private retryTimer?: ReturnType<typeof setTimeout>;
  private firstBufferedAtMs: number | undefined;
  private readonly onAppendBound: (notice: HotCacheAppendNotice) => void;

  constructor(options: HotCacheConsumerRunnerOptions) {
    if (options.spec.blocking) {
      throw new RecordingError("recording_hotcache_configuration_invalid");
    }
    this.store = options.store;
    this.spec = options.spec;
    this.onBatch = options.onBatch;
    this.batchByLane = Boolean(options.batchByLane);
    this.maxBatchSize = options.maxBatchSize ?? (this.batchByLane ? DEFAULT_BATCH_SIZE : 64);
    this.maxBatchBytes = options.maxBatchBytes ?? DEFAULT_BATCH_BYTES;
    this.flushIntervalMs = options.flushIntervalMs ?? (this.batchByLane ? DEFAULT_FLUSH_INTERVAL_MS : 0);
    this.shouldFlushImmediately = options.shouldFlushImmediately;
    this.onError = options.onError;
    this.retryDelayMs = options.retryDelayMs ?? 250;
    this.now = options.now ?? (() => performance.now());
    this.onAppendBound = (notice: HotCacheAppendNotice) => {
      if (this.stopped) return;
      if (typeof this.spec.lanes === "function" && !this.spec.lanes(notice.laneKey)) return;
      if (this.firstBufferedAtMs === undefined) this.firstBufferedAtMs = this.now();
      this.schedulePump(
        Boolean(this.shouldFlushImmediately?.({
          epoch: notice.epoch,
          chunkId: notice.chunkId,
          seq: notice.seq,
          laneKey: notice.laneKey,
          eventKind: notice.eventKind,
          invocationId: notice.invocationId,
          createdMs: notice.createdMs,
          payload: Buffer.alloc(0),
        })),
      );
    };
  }

  async start(): Promise<HotCacheConsumerHealth> {
    if (this.started) return this.store.consumerHealth(this.spec.id)!;
    this.started = true;
    const health = await this.store.registerConsumer(this.spec);
    this.store.on("append", this.onAppendBound);
    if (health.lag > 0) {
      this.firstBufferedAtMs = this.now();
      this.schedulePump(true);
    }
    return health;
  }

  health(): HotCacheConsumerHealth | null {
    return this.store.consumerHealth(this.spec.id);
  }

  private clearFlushTimer(): void {
    if (this.flushTimer) {
      clearTimeout(this.flushTimer);
      this.flushTimer = undefined;
    }
  }

  private clearRetryTimer(): void {
    if (this.retryTimer) {
      clearTimeout(this.retryTimer);
      this.retryTimer = undefined;
    }
  }

  private schedulePump(immediate = false): void {
    if (this.stopped || this.pumping || this.retryTimer) return;
    const health = this.store.consumerHealth(this.spec.id);
    if (!health || health.lag === 0) {
      this.firstBufferedAtMs = undefined;
      this.clearFlushTimer();
      return;
    }

    const force = immediate || this.draining > 0 || this.flushIntervalMs === 0 || health.lag >= this.maxBatchSize;
    if (!force) {
      const elapsed = this.firstBufferedAtMs === undefined ? 0 : Math.max(0, this.now() - this.firstBufferedAtMs);
      if (elapsed < this.flushIntervalMs) {
        if (!this.flushTimer) {
          const waitMs = Math.max(1, Math.ceil(this.flushIntervalMs - elapsed));
          this.flushTimer = setTimeout(() => {
            this.flushTimer = undefined;
            this.schedulePump(true);
          }, waitMs);
          this.flushTimer.unref?.();
        }
        return;
      }
    }

    this.clearFlushTimer();
    this.pumping = Promise.resolve().then(() => this.pump()).finally(() => {
      this.pumping = undefined;
      if (!this.stopped) {
        const after = this.store.consumerHealth(this.spec.id);
        if (after && after.lag > 0) {
          this.schedulePump(this.draining > 0 || after.lag >= this.maxBatchSize);
        } else {
          this.firstBufferedAtMs = undefined;
        }
      }
    });
  }

  private async pump(): Promise<void> {
    const laneFilter = typeof this.spec.lanes === "function" ? this.spec.lanes : undefined;
    while (!this.stopped) {
      const health = this.store.consumerHealth(this.spec.id);
      if (!health || health.lag === 0) {
        this.firstBufferedAtMs = undefined;
        return;
      }
      const rows = this.store.readAfter({
        afterSeq: health.lastSeq,
        limit: this.maxBatchSize,
        laneFilter,
      });
      if (rows.length === 0) {
        // Remaining rows belonged to filtered-out lanes; advance floor past head cleanly.
        const rawHead = this.store.readAfter({ afterSeq: health.lastSeq, limit: this.maxBatchSize });
        if (rawHead.length === 0) return;
        const tail = rawHead[rawHead.length - 1]!;
        try {
          await this.store.advanceCursor(this.spec.id, tail.chunkId, tail.seq);
        } catch (error) {
          this.handleBatchError(error, []);
          return;
        }
        continue;
      }

      if (!this.batchByLane) {
        const last = rows[rows.length - 1]!;
        const checkpoint = JSON.stringify({
          hotcache_epoch: this.store.epoch,
          chunk_id: last.chunkId,
          seq: last.seq,
        });
        try {
          await this.onBatch({ rows, checkpoint });
          await this.store.advanceCursor(this.spec.id, last.chunkId, last.seq);
        } catch (error) {
          this.handleBatchError(error, rows);
          return;
        }
        continue;
      }

      // Per-lane contiguous FIFO batching (bounded by maxBatchSize and maxBatchBytes).
      const headLane = rows[0]!.laneKey;
      const batch: HotCacheEventRow[] = [];
      let bytes = 0;
      for (const row of rows) {
        if (row.laneKey !== headLane) break;
        if (batch.length > 0 && bytes + row.payload.length > this.maxBatchBytes) break;
        batch.push(row);
        bytes += row.payload.length;
      }
      const last = batch[batch.length - 1]!;
      const checkpoint = JSON.stringify({
        hotcache_epoch: this.store.epoch,
        chunk_id: last.chunkId,
        seq: last.seq,
      });
      try {
        await this.onBatch({ rows: batch, laneKey: headLane, checkpoint });
        await this.store.advanceCursor(this.spec.id, last.chunkId, last.seq);
      } catch (error) {
        this.handleBatchError(error, batch);
        return;
      }
    }
  }

  private handleBatchError(error: unknown, rows: HotCacheEventRow[]): void {
    this.onError?.(error, rows);
    if (this.stopped) return;
    this.clearRetryTimer();
    this.retryTimer = setTimeout(() => {
      this.retryTimer = undefined;
      this.schedulePump(true);
    }, this.retryDelayMs);
    this.retryTimer.unref?.();
  }

  async drain(): Promise<void> {
    this.draining++;
    try {
      this.clearFlushTimer();
      this.schedulePump(true);
      while (this.pumping) {
        await this.pumping;
      }
      await this.store.flushPersistence();
    } finally {
      this.draining--;
    }
  }

  async stop(): Promise<void> {
    this.clearFlushTimer();
    this.clearRetryTimer();
    await this.drain();
    this.stopped = true;
    this.store.off("append", this.onAppendBound);
    while (this.pumping) {
      await this.pumping;
    }
  }
}

export interface HotCacheDispatcherLimits {
  maxEntries?: number;
  maxBytes?: number;
  maxBatchSize?: number;
  maxBatchBytes?: number;
  flushIntervalMs?: number;
}

export interface HotCacheDispatcherHooks<Context> {
  laneKey?: (context: Context) => string | undefined;
  /** Optional lane selector when sharing one HotCacheStore with non-PACT consumers. */
  laneFilter?: (laneKey: string) => boolean;
  eventKind?: (context: Context) => string;
  invocationId?: (context: Context) => string;
  nextAttemptDelayMs?: (context: Context) => number;
  onWriteFailure?: (context: Context, error: unknown) => void;
  writeBatch?: (raws: unknown[], contexts: Context[], checkpoint: string) => Promise<void>;
  shouldFlushImmediately?: (context: Context) => boolean;
  /** Optional callback notified with the durable HotCache row seq immediately after append. */
  onAppended?: (context: Context, rowSeq: number) => void;
  /** Context builder used to continuously refill durable backlog rows into the bounded working set. */
  buildContext?: (raw: unknown, row: HotCacheEventRow) => Context | null;
  now?: () => number;
  /** Optional external HotCacheStore (rotated WAL SQLite chunks). When omitted, uses an ephemeral :memory: HotCacheStore. */
  store?: HotCacheStore;
  /** Consumer ID registered on the HotCacheStore for durable cursor tracking. Default: "pact-recorder". */
  consumerId?: string;
  /**
   * Enable durable consumer semantics (SQLite-first intake without RAM rejection, continuous
   * backlog refill, retry-without-cursor-advance on failure, and frozen in-flight batch journal).
   * Defaults to true whenever backed by an on-disk HotCacheStore (!store.inMemory).
   */
  durableMode?: boolean;
  /** Minimum per-lane retry cooldown in ms after a durable write failure when nextAttemptDelayMs returns 0. Default: 25. */
  minRetryDelayMs?: number;
}

const DISPATCH_FLUSH_TIMEOUT_MS = 60_000;
const DISPATCH_MAX_ENTRIES = 4096;
const DISPATCH_MAX_BYTES = 64 * 1024 * 1024;
const UNKEYED_LANE = Symbol("hotcache_unkeyed_lane");
type LaneToken = string | typeof UNKEYED_LANE;

interface DispatchedRef<Context> {
  seq: number;
  chunkId: string;
  byteLength: number;
  context: Context;
  lane: LaneToken;
  enqueuedAt: number;
  immediate: boolean;
}

interface FrozenLaneBatch {
  seqs: number[];
  checkpoint: string;
  chunkId: string;
}

/**
 * SQLite-backed per-lane round-robin dispatcher replacing volatile RAM RecorderHotCache.
 * Raw payloads land in HotCacheStore SQLite first (triggering <1 ms EventEmitter wakes for
 * outbound push/history/after_receipt), while this dispatcher retains a bounded working set
 * of seq references per active lane, continuously refills durable backlog, freezes in-flight
 * native batch boundaries for exact crash reconciliation, and advances durable cursors only
 * after authoritative settlement.
 */
export class HotCacheLaneDispatcher<Context> {
  readonly store: HotCacheStore;
  private readonly ownsStore: boolean;
  private readonly consumerId: string;
  private readonly durableMode: boolean;
  private readonly minRetryDelayMs: number;
  private readonly laneQueues = new Map<LaneToken, DispatchedRef<Context>[]>();
  private readonly frozenBatchesByLane = new Map<LaneToken, FrozenLaneBatch>();
  private readonly frozenSeqs = new Set<number>();
  private readonly spilledMinSeq = new Map<LaneToken, { minSeq: number; chunkId: string }>();
  private readonly laneRetryUntil = new Map<LaneToken, number>();
  private readonly settledSeqs = new Set<number>();
  private readonly maxEntries: number;
  private readonly maxBytes: number;
  private readonly maxBatchSize: number;
  private readonly maxBatchBytes: number;
  private readonly flushIntervalMs: number;
  private readonly batchEnabled: boolean;
  private readonly rawNow: () => number;
  private resumeBuilder?: (raw: unknown, row: HotCacheEventRow) => Context | null;
  private lastRawNow: number | undefined;
  private monotonicElapsed = 0;
  private count = 0;
  private bytes = 0;
  private activeHydratedEntries = 0;
  private activeHydratedBytes = 0;
  private loadedUpToSeq = 0;
  private highestDispatchedSeq = 0;
  private highestDispatchedChunkId = "";
  private accepting = true;
  private halted = false;
  private draining = 0;
  private pumping?: Promise<void>;
  private cooldownTimer?: ReturnType<typeof setTimeout>;
  private cooldownDeadlineMs?: number;
  private cooldownWait?: Promise<void>;
  private resolveCooldown?: () => void;
  private closing?: Promise<void>;
  private failedDuringFlush = false;

  constructor(
    private readonly write: (raw: unknown, context: Context) => Promise<void>,
    limits: HotCacheDispatcherLimits = {},
    private readonly hooks: HotCacheDispatcherHooks<Context> = {},
  ) {
    this.maxEntries = limits.maxEntries ?? DISPATCH_MAX_ENTRIES;
    this.maxBytes = limits.maxBytes ?? DISPATCH_MAX_BYTES;
    this.batchEnabled = typeof hooks.writeBatch === "function";
    this.maxBatchSize = limits.maxBatchSize ?? (this.batchEnabled ? DEFAULT_BATCH_SIZE : 1);
    this.maxBatchBytes = limits.maxBatchBytes ?? DEFAULT_BATCH_BYTES;
    this.flushIntervalMs = limits.flushIntervalMs ?? (this.batchEnabled ? DEFAULT_FLUSH_INTERVAL_MS : 0);
    this.rawNow = hooks.now ?? (() => performance.now());
    this.resumeBuilder = hooks.buildContext;
    if (!Number.isSafeInteger(this.maxEntries) || this.maxEntries < 1 || this.maxEntries > DISPATCH_MAX_ENTRIES
      || !Number.isSafeInteger(this.maxBytes) || this.maxBytes < 1 || this.maxBytes > DISPATCH_MAX_BYTES
      || !Number.isSafeInteger(this.maxBatchSize) || this.maxBatchSize < 1 || this.maxBatchSize > DISPATCH_MAX_ENTRIES
      || !Number.isSafeInteger(this.maxBatchBytes) || this.maxBatchBytes < 1 || this.maxBatchBytes > DISPATCH_MAX_BYTES
      || !Number.isSafeInteger(this.flushIntervalMs) || this.flushIntervalMs < 0
      || this.flushIntervalMs > DISPATCH_FLUSH_TIMEOUT_MS) {
      throw new RecordingError("recording_hotcache_configuration_invalid");
    }
    this.ownsStore = !hooks.store;
    this.store = hooks.store ?? new HotCacheStore({ inMemory: true });
    this.consumerId = hooks.consumerId ?? "pact-recorder";
    this.durableMode = hooks.durableMode ?? !this.store.inMemory;
    this.minRetryDelayMs = hooks.minRetryDelayMs ?? 25;
    this.highestDispatchedChunkId = this.store.activeChunkId;
    const health = this.store.consumerHealth(this.consumerId);
    if (health) {
      this.loadedUpToSeq = health.lastSeq;
      this.highestDispatchedSeq = health.lastSeq;
      this.highestDispatchedChunkId = health.chunkId;
    }
  }

  private monotonicNow(): number {
    const raw = this.rawNow();
    if (!Number.isFinite(raw)) return this.monotonicElapsed;
    if (this.lastRawNow === undefined) {
      this.lastRawNow = raw;
      return this.monotonicElapsed;
    }
    const delta = raw - this.lastRawNow;
    this.lastRawNow = raw;
    if (delta > 0) this.monotonicElapsed += delta;
    return this.monotonicElapsed;
  }

  snapshot(): { events: number; bytes: number } {
    return {
      events: this.count + this.activeHydratedEntries,
      bytes: this.bytes + this.activeHydratedBytes,
    };
  }

  /** Total unloaded durable backlog rows currently sitting in HotCacheStore ahead of working set. */
  unloadedBacklog(): number {
    return Math.max(0, this.store.currentSeq - this.loadedUpToSeq);
  }

  halt(): void {
    this.halted = true;
    this.cancelCooldown();
  }

  private setFrozenBatch(lane: LaneToken, frozen: FrozenLaneBatch): void {
    const prev = this.frozenBatchesByLane.get(lane);
    if (prev) {
      for (const seq of prev.seqs) this.frozenSeqs.delete(seq);
    }
    this.frozenBatchesByLane.set(lane, frozen);
    for (const seq of frozen.seqs) this.frozenSeqs.add(seq);
  }

  private clearFrozenBatch(lane: LaneToken): void {
    const prev = this.frozenBatchesByLane.get(lane);
    if (!prev) return;
    this.frozenBatchesByLane.delete(lane);
    for (const seq of prev.seqs) this.frozenSeqs.delete(seq);
  }

  /**
   * Dehydrate a lane's queued entries out of RAM after its head batch is recorded frozen:
   * frozen seqs are owned by lightweight frozenBatchesByLane metadata (hydrated on demand),
   * and any trailing seqs on the lane are spilled to spilledMinSeq in strict FIFO order.
   */
  private dehydrateFrozenLaneQueue(lane: LaneToken, frozenSeqSet: Set<number>): void {
    const queue = this.laneQueues.get(lane);
    if (!queue || queue.length === 0) return;
    let firstTail: DispatchedRef<Context> | undefined;
    for (const item of queue) {
      this.count--;
      this.bytes -= item.byteLength;
      if (!frozenSeqSet.has(item.seq) && !this.settledSeqs.has(item.seq)) {
        if (!firstTail || item.seq < firstTail.seq) firstTail = item;
      }
    }
    this.laneQueues.delete(lane);
    if (firstTail) {
      this.recordSpilledSeq(lane, firstTail.seq, firstTail.chunkId);
    }
  }

  enqueue(raw: unknown, context: Context): void {
    if (!this.accepting) throw new RecordingError("recording_hotcache_closed");
    const payload = Buffer.from(JSON.stringify(raw), "utf8");
    if (!this.durableMode) {
      if (this.count >= this.maxEntries || payload.length > this.maxBytes - this.bytes) {
        throw new RecordingError("recording_hotcache_full", 429);
      }
    }
    const laneKeyStr = this.hooks.laneKey?.(context);
    const lane: LaneToken = laneKeyStr ?? UNKEYED_LANE;
    const notice = this.store.append({
      laneKey: laneKeyStr ?? "__unkeyed__",
      eventKind: this.hooks.eventKind?.(context) ?? "unknown",
      invocationId: this.hooks.invocationId?.(context) ?? `seq_${this.store.currentSeq + 1}`,
      payload,
    });
    this.hooks.onAppended?.(context, notice.seq);

    if (this.durableMode) {
      const now = this.monotonicNow();
      // Preserve strict per-lane FIFO: if this lane already has spilled rows, a frozen
      // head batch, or is actively cooling, keep the newly persisted tail in SQLite instead of
      // jumping ahead or refilling RAM with a failing lane.
      if (this.loadedUpToSeq === notice.seq - 1) {
        if (this.spilledMinSeq.has(lane) || this.frozenBatchesByLane.has(lane) || this.isLaneCooling(lane, now)) {
          this.recordSpilledSeq(lane, notice.seq, notice.chunkId);
          this.loadedUpToSeq = Math.max(this.loadedUpToSeq, notice.seq);
          this.startPump();
          return;
        }
        if (this.count >= this.maxEntries || (this.count > 0 && payload.length > this.maxBytes - this.bytes)) {
          this.spillCoolingLanesForCapacity(now, payload.length);
        }
      }
    }

    // In durableMode, only append directly to the bounded RAM working set when contiguous
    // with loadedUpToSeq and within RAM limits; otherwise leave in SQLite for ordered refill.
    const canLoadNow = !this.durableMode || (
      this.loadedUpToSeq === notice.seq - 1
      && this.count < this.maxEntries
      && (this.count === 0 || payload.length <= this.maxBytes - this.bytes)
    );
    if (canLoadNow) {
      const entry: DispatchedRef<Context> = {
        seq: notice.seq,
        chunkId: notice.chunkId,
        byteLength: payload.length,
        context,
        lane,
        enqueuedAt: this.batchEnabled && this.flushIntervalMs > 0 ? this.monotonicNow() : 0,
        immediate: this.batchEnabled ? Boolean(this.hooks.shouldFlushImmediately?.(context)) : false,
      };
      const queue = this.laneQueues.get(lane);
      if (queue) queue.push(entry);
      else this.laneQueues.set(lane, [entry]);
      this.count++;
      this.bytes += payload.length;
      this.loadedUpToSeq = Math.max(this.loadedUpToSeq, notice.seq);
    } else {
      this.refillReadySpilledLanes();
      this.refillFromStore();
    }
    this.startPump();
  }

  private hasPendingWork(): boolean {
    return this.count > 0
      || this.frozenBatchesByLane.size > 0
      || this.spilledMinSeq.size > 0
      || this.unloadedBacklog() > 0;
  }

  private isLaneCooling(lane: LaneToken, now = this.monotonicNow()): boolean {
    const localUntil = this.laneRetryUntil.get(lane);
    if (localUntil !== undefined && localUntil > now) return true;
    const head = this.laneQueues.get(lane)?.[0];
    if (head && (this.hooks.nextAttemptDelayMs?.(head.context) ?? 0) > 0) return true;
    return false;
  }

  private recordSpilledSeq(lane: LaneToken, seq: number, chunkId: string): void {
    const existing = this.spilledMinSeq.get(lane);
    if (!existing || seq < existing.minSeq) {
      this.spilledMinSeq.set(lane, { minSeq: seq, chunkId });
    }
  }

  /**
   * Spill excess queued tail rows of a cooling lane back to durable SQLite so one failing
   * lane can never monopolize the bounded working set and starve healthy sibling lanes.
   */
  private spillCoolingLaneTail(lane: LaneToken, allowFullSpill = false, now = this.monotonicNow()): number {
    if (!this.durableMode) return 0;
    const queue = this.laneQueues.get(lane);
    if (!queue || queue.length === 0) return 0;
    const head = queue[0]!;
    const keepCount = (this.frozenBatchesByLane.has(lane) || allowFullSpill) ? 0 : 1;
    if (queue.length <= keepCount) return 0;
    // Preserve any external nextAttemptDelayMs deadline when spilling the head out of RAM
    // so an externally cooled lane remains cooling until its deadline instead of thrashing.
    if (keepCount === 0) {
      const extDelay = Math.max(0, this.hooks.nextAttemptDelayMs?.(head.context) ?? 0);
      if (extDelay > 0) {
        const until = now + extDelay;
        const prev = this.laneRetryUntil.get(lane) ?? 0;
        if (until > prev) this.laneRetryUntil.set(lane, until);
      }
    }
    const removed = queue.splice(keepCount);
    let removedBytes = 0;
    for (const item of removed) removedBytes += item.byteLength;
    this.count -= removed.length;
    this.bytes -= removedBytes;
    const firstNonFrozen = removed.find(item => !this.frozenSeqs.has(item.seq));
    if (firstNonFrozen) {
      this.recordSpilledSeq(lane, firstNonFrozen.seq, firstNonFrozen.chunkId);
    }
    if (queue.length === 0) {
      this.laneQueues.delete(lane);
    }
    return removed.length;
  }

  /**
   * Reclaim bounded RAM working-set slots and/or byte capacity from cooling lanes so healthy
   * durable lanes behind them can always acquire capacity — including byte-deficit cases where
   * count < maxEntries and bytes < maxBytes but bytes + neededBytes > maxBytes.
   */
  private spillCoolingLanesForCapacity(
    now = this.monotonicNow(),
    neededBytes = 0,
    excludeLane?: LaneToken,
  ): number {
    if (!this.durableMode) return 0;
    const needsSpace = (): boolean =>
      this.count >= this.maxEntries
      || (neededBytes > 0
        ? (this.count > 0 && neededBytes > this.maxBytes - this.bytes)
        : this.bytes >= this.maxBytes);
    if (!needsSpace()) return 0;
    let spilled = 0;
    for (const lane of [...this.laneQueues.keys()]) {
      if (!needsSpace()) break;
      if (lane === excludeLane) continue;
      if (this.isLaneCooling(lane, now)) {
        spilled += this.spillCoolingLaneTail(lane, false, now);
      }
    }
    if (needsSpace()) {
      for (const lane of [...this.laneQueues.keys()]) {
        if (!needsSpace()) break;
        if (lane === excludeLane) continue;
        if (this.isLaneCooling(lane, now)) {
          spilled += this.spillCoolingLaneTail(lane, true, now);
        }
      }
    }
    return spilled;
  }

  /** Refill previously spilled rows for a single lane in strict FIFO order up to loadedUpToSeq. */
  private refillSpilledLane(lane: LaneToken): number {
    if (!this.durableMode || this.halted || this.store.isClosed) return 0;
    const buildContext = this.resumeBuilder;
    if (!buildContext) return 0;
    // Frozen head batch must resolve on-demand before any spilled tail rows on this lane load.
    if (this.frozenBatchesByLane.has(lane)) return 0;
    const now = this.monotonicNow();
    if (this.isLaneCooling(lane, now)) return 0;
    if (!this.spilledMinSeq.has(lane)) return 0;

    const laneKeyStr = lane === UNKEYED_LANE ? "__unkeyed__" : lane;
    let loaded = 0;
    while (!this.halted && this.spilledMinSeq.has(lane)) {
      let remainingSlots = this.maxEntries - this.count;
      if (remainingSlots <= 0) {
        this.spillCoolingLanesForCapacity(now, 0, lane);
        remainingSlots = this.maxEntries - this.count;
        if (remainingSlots <= 0) break;
      }
      const spilled = this.spilledMinSeq.get(lane)!;
      if (spilled.minSeq > this.loadedUpToSeq) {
        this.spilledMinSeq.delete(lane);
        break;
      }
      const pageLimit = Math.min(2000, Math.max(64, remainingSlots));
      const rows = this.store.readAfter({
        laneKey: laneKeyStr,
        afterSeq: spilled.minSeq - 1,
        limit: pageLimit,
      });
      if (rows.length === 0) {
        this.spilledMinSeq.delete(lane);
        break;
      }
      const existingQueue = this.laneQueues.get(lane);
      let existingMaxSeq = existingQueue && existingQueue.length > 0
        ? existingQueue[existingQueue.length - 1]!.seq
        : 0;
      let exhausted = false;
      let hitLimit = false;
      for (const row of rows) {
        if (row.seq > this.loadedUpToSeq) {
          exhausted = true;
          break;
        }
        if (this.settledSeqs.has(row.seq) || this.frozenSeqs.has(row.seq) || row.seq <= existingMaxSeq) {
          continue;
        }
        if (this.count > 0 && (this.count >= this.maxEntries || row.payload.length > this.maxBytes - this.bytes)) {
          this.spillCoolingLanesForCapacity(now, row.payload.length, lane);
          if (this.count > 0 && (this.count >= this.maxEntries || row.payload.length > this.maxBytes - this.bytes)) {
            this.spilledMinSeq.set(lane, { minSeq: row.seq, chunkId: row.chunkId });
            hitLimit = true;
            break;
          }
        }
        let raw: unknown;
        try {
          raw = JSON.parse(row.payload.toString("utf8"));
        } catch {
          continue;
        }
        const context = buildContext(raw, row);
        if (context === null) continue;
        // Re-check external cooldown on the newly rebuilt context so an externally cooling lane
        // stays spilled without thrashing RAM or jumping FIFO order.
        const extDelay = Math.max(0, this.hooks.nextAttemptDelayMs?.(context) ?? 0);
        if (extDelay > 0) {
          this.laneRetryUntil.set(lane, now + extDelay);
          this.spilledMinSeq.set(lane, { minSeq: row.seq, chunkId: row.chunkId });
          hitLimit = true;
          break;
        }
        const entry: DispatchedRef<Context> = {
          seq: row.seq,
          chunkId: row.chunkId,
          byteLength: row.payload.length,
          context,
          lane,
          enqueuedAt: this.batchEnabled && this.flushIntervalMs > 0 ? this.monotonicNow() : 0,
          immediate: this.batchEnabled ? Boolean(this.hooks.shouldFlushImmediately?.(context)) : false,
        };
        const queue = this.laneQueues.get(lane);
        if (queue) queue.push(entry);
        else this.laneQueues.set(lane, [entry]);
        this.count++;
        this.bytes += row.payload.length;
        existingMaxSeq = row.seq;
        loaded++;
      }
      if (hitLimit) break;
      const lastRow = rows[rows.length - 1]!;
      if (exhausted || rows.length < pageLimit || lastRow.seq >= this.loadedUpToSeq) {
        this.spilledMinSeq.delete(lane);
        break;
      }
      this.spilledMinSeq.set(lane, { minSeq: lastRow.seq + 1, chunkId: lastRow.chunkId });
    }
    return loaded;
  }

  private refillReadySpilledLanes(): number {
    if (!this.durableMode || this.spilledMinSeq.size === 0) return 0;
    let loaded = 0;
    const now = this.monotonicNow();
    for (const lane of [...this.spilledMinSeq.keys()]) {
      if (!this.isLaneCooling(lane, now) && !this.frozenBatchesByLane.has(lane)) {
        loaded += this.refillSpilledLane(lane);
      }
    }
    return loaded;
  }

  /**
   * Recover and schedule any uncommitted rows persisted in HotCacheStore ahead of this
   * consumer's durable cursor after a Gateway restart, preserving exact frozen in-flight
   * batch boundaries as lightweight metadata (hydrated strictly on-demand, one batch at a time,
   * so multi-lane recovery never bypasses the global RAM working-set budget).
   */
  resumePending(buildContext: (raw: unknown, row: HotCacheEventRow) => Context | null): number {
    this.resumeBuilder = buildContext;
    if (!this.accepting || this.halted) return 0;
    const health = this.store.consumerHealth(this.consumerId);
    if (!health) return 0;
    this.loadedUpToSeq = Math.max(this.loadedUpToSeq, health.lastSeq);
    this.highestDispatchedSeq = Math.max(this.highestDispatchedSeq, health.lastSeq);
    this.highestDispatchedChunkId = health.chunkId || this.highestDispatchedChunkId;

    // Record lightweight frozen/settled/partial-evicted journal metadata WITHOUT eagerly
    // materializing payloads into RAM.
    let frozenLaneCount = 0;
    const journalEntries = this.store.listBatchJournal(this.consumerId);
    for (const entry of journalEntries) {
      if (entry.lastSeq <= health.lastSeq) continue;
      if (entry.status === "settled" || entry.status === "evicted_partial") {
        for (const seq of entry.seqs) this.settledSeqs.add(seq);
        if (entry.lastSeq > this.highestDispatchedSeq) {
          this.highestDispatchedSeq = entry.lastSeq;
          this.highestDispatchedChunkId = entry.chunkId;
        }
      } else {
        const lane: LaneToken = entry.laneKey === "__unkeyed__" ? UNKEYED_LANE : entry.laneKey;
        if (!this.frozenBatchesByLane.has(lane)) {
          this.setFrozenBatch(lane, {
            seqs: [...entry.seqs],
            checkpoint: entry.checkpoint,
            chunkId: entry.chunkId,
          });
          frozenLaneCount++;
        }
      }
    }

    const resumed = this.refillFromStore();
    // If a settled prefix ahead of durable cursor was already committed before crash, advance cursor now.
    void this.advanceDurableCursor().catch(() => undefined);
    if (resumed > 0 || frozenLaneCount > 0 || this.hasPendingWork()) this.startPump();
    return resumed;
  }

  /** Continuously refill bounded RAM working set from durable HotCacheStore backlog in strict seq order. */
  private refillFromStore(): number {
    if (!this.durableMode || this.halted || this.store.isClosed) return 0;
    const buildContext = this.resumeBuilder;
    if (!buildContext) return 0;
    const health = this.store.consumerHealth(this.consumerId);
    if (health && health.lastSeq > this.loadedUpToSeq) {
      this.loadedUpToSeq = health.lastSeq;
    }
    if (this.loadedUpToSeq >= this.store.currentSeq) return 0;

    let loaded = 0;
    const now = this.monotonicNow();
    while (!this.halted && this.loadedUpToSeq < this.store.currentSeq) {
      let remainingSlots = this.maxEntries - this.count;
      if (remainingSlots <= 0 || this.bytes >= this.maxBytes) {
        this.spillCoolingLanesForCapacity(now);
        remainingSlots = this.maxEntries - this.count;
        if (remainingSlots <= 0) break;
      }
      const pageLimit = Math.min(2000, Math.max(64, remainingSlots));
      const rows = this.store.readAfter({ afterSeq: this.loadedUpToSeq, limit: pageLimit });
      if (rows.length === 0) {
        // Any remaining range up to currentSeq rolled off under 1 GiB cap.
        this.loadedUpToSeq = Math.max(this.loadedUpToSeq, this.store.currentSeq);
        break;
      }
      let hitByteLimit = false;
      for (const row of rows) {
        if (row.seq <= this.loadedUpToSeq) continue;
        if (this.settledSeqs.has(row.seq)) {
          this.loadedUpToSeq = row.seq;
          if (row.seq > this.highestDispatchedSeq) {
            this.highestDispatchedSeq = row.seq;
            this.highestDispatchedChunkId = row.chunkId;
          }
          continue;
        }
        // R5a: Never double-admit rows owned by a frozen in-flight batch (hydrated on-demand in pump).
        if (this.frozenSeqs.has(row.seq)) {
          this.loadedUpToSeq = row.seq;
          continue;
        }
        // R1a: Skip non-matching lanes cleanly when sharing one HotCacheStore with other consumers.
        if (this.hooks.laneFilter && !this.hooks.laneFilter(row.laneKey)) {
          this.loadedUpToSeq = row.seq;
          if (row.seq > this.highestDispatchedSeq) {
            this.highestDispatchedSeq = row.seq;
            this.highestDispatchedChunkId = row.chunkId;
          }
          continue;
        }
        const rowLane: LaneToken = row.laneKey === "__unkeyed__" ? UNKEYED_LANE : row.laneKey;
        // R3 + R5: Spill trailing rows of cooling/spilled/frozen-head lanes to durable SQLite
        // and keep scanning forward so healthy sibling lanes behind them acquire execution capacity.
        if (this.spilledMinSeq.has(rowLane) || this.frozenBatchesByLane.has(rowLane) || this.isLaneCooling(rowLane, now)) {
          this.recordSpilledSeq(rowLane, row.seq, row.chunkId);
          this.loadedUpToSeq = row.seq;
          continue;
        }
        // R3 (byte-deficit fairness): reclaim cooling lane heads when incoming healthy row needs bytes!
        if (this.count > 0 && (this.count >= this.maxEntries || row.payload.length > this.maxBytes - this.bytes)) {
          this.spillCoolingLanesForCapacity(now, row.payload.length);
          if (this.count > 0 && (this.count >= this.maxEntries || row.payload.length > this.maxBytes - this.bytes)) {
            hitByteLimit = true;
            break;
          }
        }
        this.loadedUpToSeq = row.seq;
        let raw: unknown;
        try {
          raw = JSON.parse(row.payload.toString("utf8"));
        } catch {
          continue;
        }
        const context = buildContext(raw, row);
        if (context === null) continue;
        const laneKeyStr = this.hooks.laneKey?.(context) ?? row.laneKey;
        const lane: LaneToken = laneKeyStr === "__unkeyed__" ? UNKEYED_LANE : laneKeyStr;
        const extDelay = Math.max(0, this.hooks.nextAttemptDelayMs?.(context) ?? 0);
        if (extDelay > 0) {
          const until = now + extDelay;
          if (until > (this.laneRetryUntil.get(lane) ?? 0)) {
            this.laneRetryUntil.set(lane, until);
          }
          this.recordSpilledSeq(lane, row.seq, row.chunkId);
          continue;
        }
        if (this.spilledMinSeq.has(lane) || this.frozenBatchesByLane.has(lane) || this.isLaneCooling(lane, now)) {
          this.recordSpilledSeq(lane, row.seq, row.chunkId);
          continue;
        }
        const entry: DispatchedRef<Context> = {
          seq: row.seq,
          chunkId: row.chunkId,
          byteLength: row.payload.length,
          context,
          lane,
          enqueuedAt: this.batchEnabled && this.flushIntervalMs > 0 ? this.monotonicNow() : 0,
          immediate: this.batchEnabled ? Boolean(this.hooks.shouldFlushImmediately?.(context)) : false,
        };
        const queue = this.laneQueues.get(lane);
        if (queue) queue.push(entry);
        else this.laneQueues.set(lane, [entry]);
        this.count++;
        this.bytes += row.payload.length;
        loaded++;
      }
      if (hitByteLimit) break;
    }
    return loaded;
  }

  private cancelCooldown(): void {
    if (this.cooldownTimer) {
      clearTimeout(this.cooldownTimer);
      this.cooldownTimer = undefined;
    }
    this.cooldownDeadlineMs = undefined;
    const resolve = this.resolveCooldown;
    this.cooldownWait = undefined;
    this.resolveCooldown = undefined;
    resolve?.();
  }

  private rescheduleCooldown(delayMs: number, deadlineMs: number): void {
    if (this.cooldownTimer) {
      clearTimeout(this.cooldownTimer);
      this.cooldownTimer = undefined;
    }
    this.cooldownDeadlineMs = deadlineMs;
    if (!this.cooldownWait) {
      this.cooldownWait = new Promise<void>(resolve => { this.resolveCooldown = resolve; });
    }
    this.cooldownTimer = setTimeout(() => {
      this.cooldownTimer = undefined;
      this.cooldownDeadlineMs = undefined;
      const resolve = this.resolveCooldown;
      this.cooldownWait = undefined;
      this.resolveCooldown = undefined;
      this.startPump();
      resolve?.();
    }, delayMs);
    this.cooldownTimer.unref?.();
  }

  private sliceLaneBatch(queue: DispatchedRef<Context>[]): DispatchedRef<Context>[] {
    if (!this.batchEnabled || this.maxBatchSize <= 1) return [queue[0]!];
    const batch: DispatchedRef<Context>[] = [];
    let batchBytes = 0;
    const limit = Math.min(queue.length, this.maxBatchSize);
    for (let i = 0; i < limit; i++) {
      const candidate = queue[i]!;
      if (batch.length > 0 && batchBytes + candidate.byteLength > this.maxBatchBytes) break;
      batch.push(candidate);
      batchBytes += candidate.byteLength;
    }
    return batch;
  }

  private laneDelayMs(lane: LaneToken, context: Context, now: number): number {
    const externalDelay = Math.max(0, this.hooks.nextAttemptDelayMs?.(context) ?? 0);
    const localUntil = this.laneRetryUntil.get(lane);
    const localDelay = localUntil !== undefined ? Math.max(0, localUntil - now) : 0;
    return Math.max(externalDelay, localDelay);
  }

  private inspectQueue(): {
    entries?: DispatchedRef<Context>[];
    frozenBatch?: FrozenLaneBatch;
    lane?: LaneToken;
    minDelayMs: number;
  } {
    let minDelayMs = Infinity;
    const forceFlush = this.draining > 0 || !this.accepting;
    const now = this.monotonicNow();

    // R5a: Dispatch ready frozen in-flight batches strictly on-demand (zero RAM held while cooling!).
    for (const [lane, frozen] of this.frozenBatchesByLane) {
      const localUntil = this.laneRetryUntil.get(lane);
      const localDelay = localUntil !== undefined ? Math.max(0, localUntil - now) : 0;
      if (localDelay > 0) {
        if (localDelay < minDelayMs) minDelayMs = localDelay;
        continue;
      }
      return { frozenBatch: frozen, lane, minDelayMs: 0 };
    }

    for (const [lane, queue] of this.laneQueues) {
      if (this.frozenBatchesByLane.has(lane)) continue;
      if (lane === UNKEYED_LANE) {
        for (const candidate of queue) {
          const delay = this.laneDelayMs(lane, candidate.context, now);
          if (delay === 0) return { entries: [candidate], lane, minDelayMs: 0 };
          if (delay < minDelayMs) minDelayMs = delay;
        }
        continue;
      }
      const head = queue[0]!;
      const cooldownDelay = this.laneDelayMs(lane, head.context, now);
      if (cooldownDelay > 0) {
        if (cooldownDelay < minDelayMs) minDelayMs = cooldownDelay;
        continue;
      }
      if (!this.batchEnabled) {
        return { entries: [head], lane, minDelayMs: 0 };
      }
      if (forceFlush || this.flushIntervalMs === 0 || queue.length >= this.maxBatchSize) {
        return { entries: this.sliceLaneBatch(queue), lane, minDelayMs: 0 };
      }
      let readyNow = false;
      let batchBytes = 0;
      const limit = Math.min(queue.length, this.maxBatchSize);
      for (let i = 0; i < limit; i++) {
        const item = queue[i]!;
        batchBytes += item.byteLength;
        if (item.immediate || batchBytes >= this.maxBatchBytes) {
          readyNow = true;
          break;
        }
      }
      const elapsed = Math.max(0, now - head.enqueuedAt);
      if (readyNow || elapsed >= this.flushIntervalMs) {
        return { entries: this.sliceLaneBatch(queue), lane, minDelayMs: 0 };
      }
      const waitMs = Math.min(this.flushIntervalMs, Math.max(1, this.flushIntervalMs - elapsed));
      if (waitMs < minDelayMs) minDelayMs = waitMs;
    }

    // R3: Ensure fully spilled cooling lanes still wake up when their cooldown expires.
    for (const lane of this.spilledMinSeq.keys()) {
      if (this.frozenBatchesByLane.has(lane) || this.laneQueues.has(lane)) continue;
      const localUntil = this.laneRetryUntil.get(lane);
      const delay = localUntil !== undefined ? Math.max(0, localUntil - now) : 0;
      if (delay > 0 && delay < minDelayMs) minDelayMs = delay;
    }

    return { entries: undefined, frozenBatch: undefined, lane: undefined, minDelayMs: Number.isFinite(minDelayMs) ? minDelayMs : 0 };
  }

  private async advanceDurableCursor(): Promise<void> {
    if (this.store.isClosed || !this.store.consumerHealth(this.consumerId)) return;
    let minPendingSeq = Infinity;
    let minPendingChunk = this.highestDispatchedChunkId;
    for (const q of this.laneQueues.values()) {
      const head = q[0];
      if (head && head.seq < minPendingSeq) {
        minPendingSeq = head.seq;
        minPendingChunk = head.chunkId;
      }
    }
    for (const frozen of this.frozenBatchesByLane.values()) {
      const firstSeq = frozen.seqs[0];
      if (firstSeq !== undefined && firstSeq < minPendingSeq) {
        minPendingSeq = firstSeq;
        minPendingChunk = frozen.chunkId;
      }
    }
    for (const spilled of this.spilledMinSeq.values()) {
      if (spilled.minSeq < minPendingSeq) {
        minPendingSeq = spilled.minSeq;
        minPendingChunk = spilled.chunkId;
      }
    }
    // Bound watermark by loadedUpToSeq so later live events can NEVER skip unloaded backlog!
    const upperBound = this.durableMode
      ? Math.min(this.highestDispatchedSeq, this.loadedUpToSeq)
      : this.highestDispatchedSeq;
    const watermarkSeq = Number.isFinite(minPendingSeq)
      ? Math.min(Math.max(0, minPendingSeq - 1), this.loadedUpToSeq)
      : upperBound;
    const watermarkChunk = Number.isFinite(minPendingSeq)
      ? minPendingChunk
      : this.highestDispatchedChunkId;
    if (watermarkSeq > 0 && watermarkChunk) {
      await this.store.advanceCursor(this.consumerId, watermarkChunk, watermarkSeq);
      // Trim settledSeqs already covered by the durable cursor.
      for (const seq of this.settledSeqs) {
        if (seq <= watermarkSeq) this.settledSeqs.delete(seq);
      }
    }
  }

  private async completeFrozenBatch(lane: LaneToken, seqs: readonly number[], chunkId: string): Promise<void> {
    this.clearFrozenBatch(lane);
    for (const seq of seqs) {
      this.settledSeqs.add(seq);
      if (seq > this.highestDispatchedSeq) {
        this.highestDispatchedSeq = seq;
        this.highestDispatchedChunkId = chunkId;
      }
    }
    this.refillSpilledLane(lane);
    this.refillReadySpilledLanes();
    this.refillFromStore();
    try {
      await this.advanceDurableCursor();
    } catch {
      // Persistence error is retained on HotCacheStore and surfaced on flushPersistence/close.
    }
  }

  private async completeEntries(lane: LaneToken, entries: DispatchedRef<Context>[]): Promise<void> {
    const queue = this.laneQueues.get(lane);
    if (queue) {
      let prefixMatch = queue.length >= entries.length;
      if (prefixMatch) {
        for (let i = 0; i < entries.length; i++) {
          if (queue[i] !== entries[i]) { prefixMatch = false; break; }
        }
      }
      if (prefixMatch) {
        queue.splice(0, entries.length);
        this.count -= entries.length;
        for (const entry of entries) this.bytes -= entry.byteLength;
      } else {
        for (const entry of entries) {
          const index = queue[0] === entry ? 0 : queue.indexOf(entry);
          if (index >= 0) {
            queue.splice(index, 1);
            this.count--;
            this.bytes -= entry.byteLength;
          }
        }
      }
      this.laneQueues.delete(lane);
      if (queue.length > 0) {
        this.laneQueues.set(lane, queue);
      }
    }
    for (const entry of entries) {
      if (entry.seq > this.highestDispatchedSeq) {
        this.highestDispatchedSeq = entry.seq;
        this.highestDispatchedChunkId = entry.chunkId;
      }
    }

    // Refill any spilled tail for this lane first (strict FIFO), then other ready spilled lanes
    // and forward durable backlog before computing the contiguous watermark.
    if (this.spilledMinSeq.has(lane)) {
      this.refillSpilledLane(lane);
    }
    this.refillReadySpilledLanes();
    this.refillFromStore();

    try {
      await this.advanceDurableCursor();
    } catch {
      // Persistence error is retained on HotCacheStore and surfaced on flushPersistence/close.
    }
  }

  private startPump(): void {
    if (this.pumping || this.halted) return;
    if (this.durableMode) {
      this.refillReadySpilledLanes();
      if (this.unloadedBacklog() > 0 && this.count < this.maxEntries) {
        this.refillFromStore();
      }
    }
    if (!this.hasPendingWork()) return;
    let inspection = this.inspectQueue();
    if (!inspection.entries && !inspection.frozenBatch && this.durableMode
      && (this.unloadedBacklog() > 0 || this.spilledMinSeq.size > 0)) {
      const spilled = this.spillCoolingLanesForCapacity();
      const reloaded = this.refillReadySpilledLanes() + this.refillFromStore();
      if (spilled > 0 || reloaded > 0) {
        inspection = this.inspectQueue();
      }
    }
    const { entries, frozenBatch, minDelayMs } = inspection;
    if (!entries && !frozenBatch && minDelayMs > 0) {
      const scheduleDelay = Math.max(1, Math.ceil(minDelayMs));
      const deadlineMs = this.monotonicNow() + scheduleDelay;
      if (this.cooldownTimer && this.cooldownDeadlineMs !== undefined && deadlineMs >= this.cooldownDeadlineMs) {
        return;
      }
      this.rescheduleCooldown(scheduleDelay, deadlineMs);
      return;
    }
    if (!entries && !frozenBatch) return;
    this.cancelCooldown();
    this.pumping = Promise.resolve().then(() => this.pump()).finally(() => {
      this.pumping = undefined;
      this.startPump();
    });
  }

  private async pump(): Promise<void> {
    while (!this.halted) {
      if (this.durableMode) {
        this.refillReadySpilledLanes();
        if (this.unloadedBacklog() > 0 && this.count < this.maxEntries) {
          this.refillFromStore();
        }
      }
      if (!this.hasPendingWork()) return;
      let inspection = this.inspectQueue();
      if (!inspection.entries && !inspection.frozenBatch && this.durableMode
        && (this.unloadedBacklog() > 0 || this.spilledMinSeq.size > 0)) {
        const spilled = this.spillCoolingLanesForCapacity();
        const reloaded = this.refillReadySpilledLanes() + this.refillFromStore();
        if (spilled > 0 || reloaded > 0) {
          inspection = this.inspectQueue();
        }
      }
      const { entries, frozenBatch, lane } = inspection;
      if ((!entries && !frozenBatch) || lane === undefined) return;
      const laneKeyStr = lane === UNKEYED_LANE ? "__unkeyed__" : lane;

      // R5a + R5b: On-demand bounded dispatch of a frozen in-flight batch (never retaining payloads
      // in RAM while cooling, and never silently shrinking a partially evicted straddling batch).
      if (frozenBatch) {
        const buildContext = this.resumeBuilder;
        const expectedSeqs = frozenBatch.seqs.filter(seq => !this.settledSeqs.has(seq));
        const rowMap = this.store.readRowsBySeqAnyChunk(expectedSeqs);

        if (expectedSeqs.length === 0 || rowMap.size === 0) {
          // Entire frozen batch already settled or rolled off under 1 GiB cap.
          this.store.markBatchSettled(this.consumerId, laneKeyStr, frozenBatch.seqs[0]!);
          this.laneRetryUntil.delete(lane);
          await this.completeFrozenBatch(lane, frozenBatch.seqs, frozenBatch.chunkId);
          continue;
        }

        if (rowMap.size < expectedSeqs.length) {
          // R5b: Chunk-straddling partial hard-cap eviction! NEVER shrink the frozen batch or
          // replay the surviving subset under the original checkpoint. Record an explicit visible
          // partial_batch_rolled_off gap, preserve original journal identity as evicted_partial,
          // and advance cleanly to healthy siblings and post-gap suffix.
          this.store.markBatchEvictedPartial(this.consumerId, laneKeyStr, frozenBatch.seqs[0]!, {
            fromSeq: frozenBatch.seqs[0]!,
            toSeq: frozenBatch.seqs[frozenBatch.seqs.length - 1]!,
            missedCount: frozenBatch.seqs.length,
            chunkId: frozenBatch.chunkId,
          });
          this.laneRetryUntil.delete(lane);
          await this.completeFrozenBatch(lane, frozenBatch.seqs, frozenBatch.chunkId);
          continue;
        }

        const raws: unknown[] = [];
        const contexts: Context[] = [];
        let hydratedBytes = 0;
        let lastChunkId = frozenBatch.chunkId;
        for (const seq of expectedSeqs) {
          const row = rowMap.get(seq)!;
          let raw: unknown;
          try {
            raw = JSON.parse(row.payload.toString("utf8"));
          } catch {
            continue;
          }
          const context = buildContext ? buildContext(raw, row) : null;
          if (context === null) continue;
          raws.push(raw);
          contexts.push(context);
          hydratedBytes += row.payload.length;
          lastChunkId = row.chunkId;
        }

        if (raws.length === 0) {
          this.store.markBatchSettled(this.consumerId, laneKeyStr, frozenBatch.seqs[0]!);
          this.laneRetryUntil.delete(lane);
          await this.completeFrozenBatch(lane, frozenBatch.seqs, lastChunkId);
          continue;
        }

        // Honor any external lane cooldown before calling writeBatch; dehydrate immediately.
        const extDelay = Math.max(0, this.hooks.nextAttemptDelayMs?.(contexts[0]!) ?? 0);
        if (extDelay > 0) {
          this.laneRetryUntil.set(lane, this.monotonicNow() + extDelay);
          continue;
        }

        this.activeHydratedEntries = raws.length;
        this.activeHydratedBytes = hydratedBytes;
        try {
          if (this.batchEnabled && this.hooks.writeBatch) {
            await this.hooks.writeBatch(raws, contexts, frozenBatch.checkpoint);
          } else {
            await this.write(raws[0]!, contexts[0]!);
          }
        } catch (error) {
          if (this.halted) return;
          const lastCtx = contexts[contexts.length - 1]!;
          this.hooks.onWriteFailure?.(lastCtx, error);
          const retryDelay = Math.max(
            this.minRetryDelayMs,
            this.hooks.nextAttemptDelayMs?.(lastCtx) ?? 0,
          );
          this.laneRetryUntil.set(lane, this.monotonicNow() + retryDelay);
          if (!this.accepting) {
            this.failedDuringFlush = true;
            this.halt();
            return;
          }
          this.refillReadySpilledLanes();
          this.refillFromStore();
          continue;
        } finally {
          // Dehydrate immediately after dispatch so cooling frozen lanes consume 0 RAM!
          this.activeHydratedEntries = 0;
          this.activeHydratedBytes = 0;
        }

        if (this.halted) return;
        this.store.markBatchSettled(this.consumerId, laneKeyStr, frozenBatch.seqs[0]!);
        this.laneRetryUntil.delete(lane);
        await this.completeFrozenBatch(lane, frozenBatch.seqs, lastChunkId);
        continue;
      }

      // Ordinary (non-frozen) lane batch from bounded RAM working set.
      const queueEntries = entries!;
      const rowMap = this.store.readRowsBySeq(queueEntries);
      const raws: unknown[] = [];
      const contexts: Context[] = [];
      const liveEntries: DispatchedRef<Context>[] = [];
      let lastChunkId = queueEntries[queueEntries.length - 1]!.chunkId;
      let lastSeq = queueEntries[queueEntries.length - 1]!.seq;
      for (const entry of queueEntries) {
        const row = rowMap.get(entry.seq);
        if (!row) continue; // Rolled off under 1 GB hard cap
        raws.push(JSON.parse(row.payload.toString("utf8")));
        contexts.push(entry.context);
        liveEntries.push(entry);
        lastChunkId = row.chunkId;
        lastSeq = row.seq;
      }

      if (raws.length === 0) {
        // Every entry in this batch was rolled off under 1 GiB cap (already recorded as rolled_off gap).
        this.clearFrozenBatch(lane);
        this.laneRetryUntil.delete(lane);
        await this.completeEntries(lane, queueEntries);
        continue;
      }

      const checkpoint = JSON.stringify({
        hotcache_epoch: this.store.epoch,
        chunk_id: lastChunkId,
        seq: lastSeq,
      });

      if (this.durableMode) {
        const liveSeqs = liveEntries.map(e => e.seq);
        this.setFrozenBatch(lane, { seqs: liveSeqs, checkpoint, chunkId: lastChunkId });
        this.store.recordInFlightBatch({
          consumerId: this.consumerId,
          laneKey: laneKeyStr,
          firstSeq: liveSeqs[0]!,
          lastSeq,
          epoch: this.store.epoch,
          chunkId: lastChunkId,
          seqs: liveSeqs,
          checkpoint,
          status: "inflight",
          createdMs: Date.now(),
        });
      }

      try {
        if (this.batchEnabled && this.hooks.writeBatch) {
          await this.hooks.writeBatch(raws, contexts, checkpoint);
        } else {
          await this.write(raws[0]!, contexts[0]!);
        }
      } catch (error) {
        if (this.halted) return;
        this.hooks.onWriteFailure?.(liveEntries[liveEntries.length - 1]!.context, error);
        if (this.durableMode) {
          // R2 + R3 + R5a: NEVER drop or advance cursor on failed/uncertain PACT write!
          // Keep lightweight frozen batch metadata pinned for exact reconciliation retry,
          // dehydrate this cooling lane out of RAM completely (spilling trailing rows to SQLite),
          // and refill immediately so healthy sibling lanes run without byte or entry starvation.
          const retryDelay = Math.max(
            this.minRetryDelayMs,
            this.hooks.nextAttemptDelayMs?.(liveEntries[liveEntries.length - 1]!.context) ?? 0,
          );
          const now = this.monotonicNow();
          this.laneRetryUntil.set(lane, now + retryDelay);
          if (!this.accepting) {
            this.failedDuringFlush = true;
            this.halt();
            return;
          }
          this.dehydrateFrozenLaneQueue(lane, new Set(liveEntries.map(e => e.seq)));
          this.refillReadySpilledLanes();
          this.refillFromStore();
          continue;
        }
        // Legacy ephemeral in-memory mode: preserve pre-existing drop-on-uncertainty test semantics.
        if (!this.accepting) this.failedDuringFlush = true;
        if (this.halted) return;
        await this.completeEntries(lane, queueEntries);
        continue;
      }

      if (this.halted) return;
      if (this.durableMode) {
        this.store.markBatchSettled(this.consumerId, laneKeyStr, liveEntries[0]!.seq);
        this.clearFrozenBatch(lane);
        this.laneRetryUntil.delete(lane);
        for (const e of liveEntries) this.settledSeqs.add(e.seq);
      }
      await this.completeEntries(lane, queueEntries);
    }
  }

  async drain(): Promise<void> {
    this.draining++;
    try {
      while (!this.halted) {
        this.refillReadySpilledLanes();
        this.refillFromStore();
        this.startPump();
        if (this.pumping) {
          await this.pumping;
          continue;
        }
        if (this.cooldownWait) {
          await this.cooldownWait;
          continue;
        }
        if (this.count === 0 && this.frozenBatchesByLane.size === 0 && this.spilledMinSeq.size === 0 && this.unloadedBacklog() > 0) {
          continue;
        }
        break;
      }
      if (this.hasPendingWork()) {
        throw new RecordingError("recording_hotcache_unflushed");
      }
      await this.advanceDurableCursor();
      await this.store.flushPersistence();
    } finally {
      this.draining--;
    }
  }

  close(closeWriter: (mode: WorkerCloseMode) => Promise<void>, timeoutMs = DISPATCH_FLUSH_TIMEOUT_MS): Promise<void> {
    if (this.closing) return this.closing;
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 1 || timeoutMs > DISPATCH_FLUSH_TIMEOUT_MS) {
      return Promise.reject(new RecordingError("recording_hotcache_configuration_invalid"));
    }
    this.accepting = false;
    return this.closing = (async () => {
      let timer: ReturnType<typeof setTimeout> | undefined;
      try {
        await Promise.race([this.drain(), new Promise<never>((_, reject) => {
          timer = setTimeout(() => reject(new RecordingError("recording_hotcache_unflushed")), timeoutMs);
        })]);
      } catch {
        this.halt();
      } finally {
        clearTimeout(timer);
        try { await closeWriter(this.halted ? "cancel" : "finalize"); }
        finally {
          while (this.pumping) await this.pumping;
          if (this.ownsStore) await this.store.close();
        }
      }
      if (this.hasPendingWork() || this.failedDuringFlush) {
        throw new RecordingError("recording_hotcache_unflushed");
      }
    })();
  }
}
