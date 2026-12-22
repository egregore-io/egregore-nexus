/**
 * T-1868 Slice 3b: `gateway_processing_owner` ownership & cutover generation fence guard
 * for legacy Gateway consumers (`GatewayHookService`, `GatewayProjectionService`).
 *
 * Ensures that production legacy consumers acquire `BEGIN IMMEDIATE` ownership on
 * `gateway_processing_owner` and verify `gateway_cutover_generation_fence.phase === 'rolled_back'`
 * (and zero unresolved cutover effects) BEFORE replaying pending/failed
 * `projection_after_commit_obligations` or `hook_receipt_completion` retries.
 *
 * Multiple legacy consumers in the SAME Gateway process (e.g. `GatewayHookService`
 * and `GatewayProjectionService` started by `gateway-serve-impl.mjs`) share a single
 * reference-counted `BEGIN IMMEDIATE` handle per canonical `ownerLockPath` so they do
 * not self-deadlock while still failing closed against any external `CutoverDrainFence`
 * or competing Gateway process.
 */

import { lstatSync, mkdirSync, statSync, type Stats } from "node:fs";
import { dirname, isAbsolute, join, resolve } from "node:path";
import { DatabaseSync } from "node:sqlite";

import type { Client } from "@libsql/client";
import {
  collectConfiguredAdapterStateDbPaths,
  getPluginDbAdapterMetadata,
} from "./pluginDbClientAdapter";

export type LegacyConsumerFenceErrorCode =
  | "owner_locked"
  | "cutover_fenced"
  | "unresolved_effects"
  | "invalid_owner_lock_path";

export class LegacyConsumerFenceError extends Error {
  readonly code: LegacyConsumerFenceErrorCode;
  readonly phase?: string;

  constructor(code: LegacyConsumerFenceErrorCode, message: string, phase?: string) {
    super(message);
    this.name = "LegacyConsumerFenceError";
    this.code = code;
    if (phase !== undefined) {
      this.phase = phase;
    }
  }
}

export interface LegacyConsumerOwnershipOptions {
  db: Client;
  /** Explicit absolute path to the `gateway_processing_owner` SQLite lock file. */
  ownerLockPath?: string;
  /** Environment override lookup (`NEXUS_GATEWAY_OWNER_LOCK_PATH`). Defaults to `process.env`. */
  env?: NodeJS.ProcessEnv;
}

export interface LegacyConsumerOwnerLease {
  readonly ownerLockPath: string | null;
  /** Re-verify that the held ownership lock still permits legacy consumer replay. */
  assertStillAllowed(): void;
  /** Idempotently release this consumer's reference on `gateway_processing_owner`. */
  release(): void;
}

interface ProcessOwnerLockEntry {
  readonly db: DatabaseSync;
  readonly canonicalPath: string;
  refCount: number;
}

const activeProcessLocks = new Map<string, ProcessOwnerLockEntry>();

const DEFAULT_OWNER_LOCK_FILENAME = "gateway-processing-owner.lock";

interface StateDbDiscovery {
  readonly isMemoryMain: boolean;
  readonly mainFile: string | null;
  readonly stateDbFiles: string[];
}

async function inspectStateDatabases(db: Client): Promise<StateDbDiscovery> {
  const adapterMeta = getPluginDbAdapterMetadata(db);
  if (adapterMeta) {
    // Plugin DB adapters talk to the daemon's `plugin.db.*` IPC surface, which forbids PRAGMA
    // statements; use the adapter's authoritative state DB paths instead.
    return {
      isMemoryMain: false,
      mainFile: null,
      stateDbFiles: collectConfiguredAdapterStateDbPaths(adapterMeta, process.env),
    };
  }
  let res;
  try {
    res = await db.execute("PRAGMA database_list");
  } catch (error) {
    throw new LegacyConsumerFenceError(
      "invalid_owner_lock_path",
      `failed to inspect state DB via PRAGMA database_list: ${error instanceof Error ? error.message : String(error)}`,
    );
  }
  if (!res || !Array.isArray(res.rows) || res.rows.length === 0) {
    throw new LegacyConsumerFenceError(
      "invalid_owner_lock_path",
      "PRAGMA database_list returned no database entries",
    );
  }

  let mainRow: Record<string, unknown> | undefined;
  const stateDbFiles: string[] = [];

  for (const row of res.rows) {
    if (!row || typeof row !== "object") {
      throw new LegacyConsumerFenceError(
        "invalid_owner_lock_path",
        "PRAGMA database_list returned a malformed row",
      );
    }
    const name = row.name;
    const file = row.file;
    if (typeof name !== "string" || name.length === 0 || typeof file !== "string") {
      throw new LegacyConsumerFenceError(
        "invalid_owner_lock_path",
        `PRAGMA database_list returned malformed entry (name=${String(name)}, file=${String(file)})`,
      );
    }
    if (name === "main") {
      mainRow = row as Record<string, unknown>;
    }
    if (file !== "" && file !== ":memory:") {
      if (!isAbsolute(file)) {
        throw new LegacyConsumerFenceError(
          "invalid_owner_lock_path",
          `PRAGMA database_list returned non-absolute database path for ${name}: ${file}`,
        );
      }
      stateDbFiles.push(file);
    }
  }

  if (!mainRow) {
    throw new LegacyConsumerFenceError(
      "invalid_owner_lock_path",
      "PRAGMA database_list did not include a 'main' database entry",
    );
  }

  const mainFileRaw = mainRow.file as string;
  const isMemoryMain = mainFileRaw === "" || mainFileRaw === ":memory:";
  return {
    isMemoryMain,
    mainFile: isMemoryMain ? null : mainFileRaw,
    stateDbFiles,
  };
}

function rejectSymlinkOrStateAlias(lockPath: string, stateDbFiles: readonly string[]): void {
  const canonicalLock = resolve(lockPath);
  for (const stateFile of stateDbFiles) {
    if (resolve(stateFile) === canonicalLock) {
      throw new LegacyConsumerFenceError(
        "invalid_owner_lock_path",
        `ownerLockPath must not alias state DB: ${lockPath}`,
      );
    }
  }
  const lst = lstatSync(lockPath, { throwIfNoEntry: false });
  if (lst?.isSymbolicLink()) {
    throw new LegacyConsumerFenceError(
      "invalid_owner_lock_path",
      `ownerLockPath must not be a symlink: ${lockPath}`,
    );
  }
  const lockStat: Stats | undefined = statSync(lockPath, { throwIfNoEntry: false });
  if (lockStat) {
    for (const stateFile of stateDbFiles) {
      const stateStat = statSync(stateFile, { throwIfNoEntry: false });
      if (stateStat && lockStat.dev === stateStat.dev && lockStat.ino === stateStat.ino) {
        throw new LegacyConsumerFenceError(
          "invalid_owner_lock_path",
          `ownerLockPath inode aliases state DB: ${lockPath}`,
        );
      }
    }
  }
}

function verifyCutoverFenceAllowsLegacy(ownerDb: DatabaseSync, lockPath: string): void {
  const fenceTable = ownerDb
    .prepare(
      "SELECT 1 AS ok FROM sqlite_master WHERE type = 'table' AND name = 'gateway_cutover_generation_fence' LIMIT 1",
    )
    .get() as { ok?: number } | undefined;

  if (fenceTable?.ok === 1) {
    const fenceRow = ownerDb
      .prepare("SELECT generation, phase FROM gateway_cutover_generation_fence WHERE singleton = 1 LIMIT 1")
      .get() as { generation?: number; phase?: string } | undefined;
    if (fenceRow && fenceRow.phase !== "rolled_back") {
      throw new LegacyConsumerFenceError(
        "cutover_fenced",
        `legacy consumer startup refused: gateway_cutover_generation_fence is active (phase=${String(fenceRow.phase)}, generation=${String(fenceRow.generation ?? "?")}) at ${lockPath}`,
        fenceRow.phase,
      );
    }
  }

  const unresolvedTable = ownerDb
    .prepare(
      "SELECT 1 AS ok FROM sqlite_master WHERE type = 'table' AND name = 'gateway_cutover_unresolved_effects' LIMIT 1",
    )
    .get() as { ok?: number } | undefined;

  if (unresolvedTable?.ok === 1) {
    const cols = ownerDb
      .prepare("PRAGMA table_info(gateway_cutover_unresolved_effects)")
      .all() as Array<{ name?: string }>;
    const hasReconciledAt = cols.some((c) => c.name === "reconciled_at");
    const row = ownerDb
      .prepare(
        hasReconciledAt
          ? "SELECT COUNT(*) AS cnt FROM gateway_cutover_unresolved_effects WHERE reconciled_at IS NULL"
          : "SELECT COUNT(*) AS cnt FROM gateway_cutover_unresolved_effects",
      )
      .get() as { cnt?: number } | undefined;
    if (Number(row?.cnt ?? 0) > 0) {
      throw new LegacyConsumerFenceError(
        "unresolved_effects",
        `legacy consumer startup refused: ${Number(row?.cnt ?? 0)} unresolved cutover side effect(s) pending reconciliation at ${lockPath}`,
      );
    }
  }
}

/**
 * Resolve the `gateway_processing_owner` SQLite lock path for a legacy consumer:
 * 1. Explicit `options.ownerLockPath` (must be absolute).
 * 2. `env.NEXUS_GATEWAY_OWNER_LOCK_PATH` (must be absolute when set).
 * 3. Sibling `gateway-processing-owner.sqlite3` alongside the file-backed `db` (from `PRAGMA database_list`).
 * 4. `null` for pure `:memory:` databases when no explicit lock path is configured.
 */
export async function resolveLegacyOwnerLockPath(
  options: LegacyConsumerOwnershipOptions,
): Promise<{ lockPath: string | null; stateDbFiles: string[] }> {
  const adapterMeta = getPluginDbAdapterMetadata(options.db);
  if (adapterMeta) {
    const env = options.env ?? process.env;
    const stateDbFiles = collectConfiguredAdapterStateDbPaths(adapterMeta, env);
    const explicit = options.ownerLockPath?.trim() || env.NEXUS_GATEWAY_OWNER_LOCK_PATH?.trim() || "";
    if (explicit) {
      if (!isAbsolute(explicit)) {
        throw new LegacyConsumerFenceError(
          "invalid_owner_lock_path",
          `ownerLockPath must be absolute: ${explicit}`,
        );
      }
      if (adapterMeta.stateDbPaths.length === 0 || stateDbFiles.length === 0) {
        throw new LegacyConsumerFenceError(
          "invalid_owner_lock_path",
          "explicit ownerLockPath is unsupported on PluginDbClientAdapter without verified stateDbPaths for inode-alias safety",
        );
      }
      return {
        lockPath: resolve(explicit),
        stateDbFiles,
      };
    }
    if (adapterMeta.defaultOwnerLockPath) {
      return {
        lockPath: adapterMeta.defaultOwnerLockPath,
        stateDbFiles,
      };
    }
    // In-memory unit-test pluginDb mock without configured nexusHome: never touch host ~/.nexus.
    return { lockPath: null, stateDbFiles: [] };
  }
  // Always inspect state DBs first (even when ownerLockPath is explicitly provided) so
  // failed/malformed DB discovery fails closed and inode-alias protection always runs.
  const discovery = await inspectStateDatabases(options.db);
  const env = options.env ?? process.env;
  const explicit = options.ownerLockPath?.trim() || env.NEXUS_GATEWAY_OWNER_LOCK_PATH?.trim() || "";
  if (explicit) {
    if (!isAbsolute(explicit)) {
      throw new LegacyConsumerFenceError(
        "invalid_owner_lock_path",
        `ownerLockPath must be absolute: ${explicit}`,
      );
    }
    return { lockPath: resolve(explicit), stateDbFiles: discovery.stateDbFiles };
  }
  if (discovery.isMemoryMain && discovery.stateDbFiles.length === 0) {
    return { lockPath: null, stateDbFiles: [] };
  }
  if (!discovery.mainFile) {
    throw new LegacyConsumerFenceError(
      "invalid_owner_lock_path",
      "unable to derive ownerLockPath from attached state databases without an explicit ownerLockPath",
    );
  }
  return {
    lockPath: join(dirname(resolve(discovery.mainFile)), DEFAULT_OWNER_LOCK_FILENAME),
    stateDbFiles: discovery.stateDbFiles,
  };
}

/**
 * Acquire `gateway_processing_owner` (`BEGIN IMMEDIATE`) and verify the durable cutover fence
 * before any legacy consumer replays `projection_after_commit_obligations` or
 * `hook_receipt_completion` retries.
 */
export async function acquireLegacyConsumerOwnership(
  options: LegacyConsumerOwnershipOptions,
): Promise<LegacyConsumerOwnerLease> {
  const { lockPath, stateDbFiles } = await resolveLegacyOwnerLockPath(options);
  if (!lockPath) {
    return {
      ownerLockPath: null,
      assertStillAllowed() {
        // Pure :memory: DB with no configured ownerLockPath.
      },
      release() {
        // No-op.
      },
    };
  }

  rejectSymlinkOrStateAlias(lockPath, stateDbFiles);
  const canonicalPath = resolve(lockPath);
  const parentDir = dirname(canonicalPath);
  const parentLst = lstatSync(parentDir, { throwIfNoEntry: false });
  if (parentLst?.isSymbolicLink()) {
    throw new LegacyConsumerFenceError(
      "invalid_owner_lock_path",
      `ownerLockPath parent directory must not be a symlink: ${parentDir}`,
    );
  }
  if (!parentLst) {
    mkdirSync(parentDir, { recursive: true, mode: 0o700 });
  }

  let entry = activeProcessLocks.get(canonicalPath);
  let createdFresh = false;

  if (!entry) {
    let ownerDb: DatabaseSync | undefined;
    try {
      ownerDb = new DatabaseSync(canonicalPath, { timeout: 0 });
      rejectSymlinkOrStateAlias(canonicalPath, stateDbFiles);
      ownerDb.exec(`
        CREATE TABLE IF NOT EXISTS gateway_processing_owner (singleton INTEGER PRIMARY KEY CHECK(singleton=1));
        BEGIN IMMEDIATE;
        INSERT OR IGNORE INTO gateway_processing_owner VALUES(1);
      `);
    } catch (error) {
      if (ownerDb) {
        try { ownerDb.exec("ROLLBACK"); } catch { /* ignore */ }
        try { ownerDb.close(); } catch { /* ignore */ }
      }
      if (error instanceof LegacyConsumerFenceError) throw error;
      throw new LegacyConsumerFenceError(
        "owner_locked",
        `gateway_processing_owner lock unavailable at ${canonicalPath}: ${error instanceof Error ? error.message : String(error)}`,
      );
    }

    try {
      verifyCutoverFenceAllowsLegacy(ownerDb, canonicalPath);
    } catch (error) {
      try { ownerDb.exec("ROLLBACK"); } catch { /* ignore */ }
      try { ownerDb.close(); } catch { /* ignore */ }
      throw error;
    }

    entry = { db: ownerDb, canonicalPath, refCount: 1 };
    activeProcessLocks.set(canonicalPath, entry);
    createdFresh = true;
  } else {
    // Re-verify fence under the already-held BEGIN IMMEDIATE transaction before granting another lease.
    verifyCutoverFenceAllowsLegacy(entry.db, canonicalPath);
    entry.refCount += 1;
  }

  const heldEntry = entry;
  let released = false;

  return {
    ownerLockPath: canonicalPath,
    assertStillAllowed() {
      if (released) {
        throw new LegacyConsumerFenceError(
          "owner_locked",
          `legacy consumer ownership lease already released for ${canonicalPath}`,
        );
      }
      verifyCutoverFenceAllowsLegacy(heldEntry.db, canonicalPath);
    },
    release() {
      if (released) return;
      released = true;
      heldEntry.refCount -= 1;
      if (heldEntry.refCount <= 0) {
        if (activeProcessLocks.get(canonicalPath) === heldEntry) {
          activeProcessLocks.delete(canonicalPath);
        }
        try { heldEntry.db.exec("ROLLBACK"); } catch { /* ignore */ }
        try { heldEntry.db.close(); } catch { /* ignore */ }
      }
    },
  };
}
