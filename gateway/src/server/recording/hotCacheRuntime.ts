import { homedir } from "node:os";
import { join, resolve } from "node:path";

import type { Client } from "@libsql/client";

import { getGatewayStore } from "../store/client";
import {
  GatewayHotCacheCursorRepo,
  type HotCacheCursorStore,
} from "../store/repos/hotCacheCursors";
import { RecordingError } from "./config";
import {
  DEFAULT_MAX_CHUNK_BYTES,
  DEFAULT_MAX_CHUNKS,
  HotCacheStore,
  MAX_HOTCACHE_CHUNKS,
  MIN_HOTCACHE_CHUNKS,
} from "./hotCacheSqlite";

export interface GatewayHotCacheRuntimeOptions {
  env?: NodeJS.ProcessEnv;
  db?: Client;
  cursorStore?: HotCacheCursorStore;
  rootDir?: string;
  maxChunkBytes?: number;
  maxChunks?: number;
  /**
   * Hold a startup bootstrap barrier on passed-chunk pruning until releaseGatewayHotCacheBootstrap()
   * is called after all Gateway consumers have registered. Default: false.
   */
  pausePruningUntilReady?: boolean;
}

let sharedHotCache: Promise<HotCacheStore> | undefined;
let activeHotCache: HotCacheStore | undefined;
let closingHotCache: Promise<void> | undefined;

export function resolveGatewayHotCacheDir(env: NodeJS.ProcessEnv = process.env): string {
  const override = env.NEXUS_HOTCACHE_ROOT?.trim();
  if (override) return resolve(override);
  const nexusHome = env.NEXUS_HOME?.trim() || join(homedir(), ".nexus");
  return resolve(join(nexusHome, "gateway", "hotcache"));
}

function parsePositiveIntegerEnv(raw: string): number {
  if (!/^[0-9]+$/.test(raw)) {
    throw new RecordingError("recording_hotcache_configuration_invalid");
  }
  const parsed = Number(raw);
  if (!Number.isSafeInteger(parsed) || parsed < 1) {
    throw new RecordingError("recording_hotcache_configuration_invalid");
  }
  return parsed;
}

/**
 * Resolve configurable Gateway Hot-Cache SQLite retention bounds from env:
 * - Default: 256 MiB (4 x 64 MiB chunks)
 * - Clamp range: 128 MiB min (2 chunks) .. 1 GiB max (16 x 64 MiB chunks)
 * - Supports NEXUS_HOTCACHE_MAX_MIB (takes precedence) or NEXUS_HOTCACHE_MAX_CHUNKS.
 */
export function resolveGatewayHotCacheLimits(
  env: NodeJS.ProcessEnv = process.env,
): { maxChunkBytes: number; maxChunks: number } {
  const rawMib = env.NEXUS_HOTCACHE_MAX_MIB?.trim();
  if (rawMib) {
    const mib = parsePositiveIntegerEnv(rawMib);
    const chunks = Math.ceil(mib / 64);
    return {
      maxChunkBytes: DEFAULT_MAX_CHUNK_BYTES,
      maxChunks: Math.min(MAX_HOTCACHE_CHUNKS, Math.max(MIN_HOTCACHE_CHUNKS, chunks)),
    };
  }
  const rawChunks = env.NEXUS_HOTCACHE_MAX_CHUNKS?.trim();
  if (rawChunks) {
    const chunks = parsePositiveIntegerEnv(rawChunks);
    return {
      maxChunkBytes: DEFAULT_MAX_CHUNK_BYTES,
      maxChunks: Math.min(MAX_HOTCACHE_CHUNKS, Math.max(MIN_HOTCACHE_CHUNKS, chunks)),
    };
  }
  return {
    maxChunkBytes: DEFAULT_MAX_CHUNK_BYTES,
    maxChunks: DEFAULT_MAX_CHUNKS,
  };
}

/**
 * Start (or return) the process-wide durable Gateway HotCacheStore backed by
 * GatewayHotCacheCursorRepo(gateway.db) with 0o700/0o600 permissions.
 * Pre-hydrates all persisted same-epoch consumer cursor floors so fast consumers
 * cannot unlink closed chunks needed by slower consumers during staggered startup.
 */
export function startGatewayHotCache(
  options: GatewayHotCacheRuntimeOptions = {},
): Promise<HotCacheStore> {
  sharedHotCache ??= (async () => {
    if (closingHotCache) await closingHotCache;
    const env = options.env ?? process.env;
    const envLimits = resolveGatewayHotCacheLimits(env);
    const cursorStore = options.cursorStore
      ?? new GatewayHotCacheCursorRepo(options.db ?? (await getGatewayStore(env)));
    const store = new HotCacheStore({
      rootDir: options.rootDir ?? resolveGatewayHotCacheDir(env),
      cursorStore,
      maxChunkBytes: options.maxChunkBytes ?? envLimits.maxChunkBytes,
      maxChunks: options.maxChunks ?? envLimits.maxChunks,
    });
    if (options.pausePruningUntilReady) {
      store.setPruningPaused(true);
    }
    await store.hydratePersistedCursors();
    activeHotCache = store;
    return store;
  })();
  return sharedHotCache;
}

/** Release the startup bootstrap pruning barrier once all Gateway consumers have registered. */
export function releaseGatewayHotCacheBootstrap(): void {
  if (activeHotCache && !activeHotCache.isClosed) {
    activeHotCache.setPruningPaused(false);
  }
}

/** Return the active process-wide Gateway HotCacheStore if started. */
export function getGatewayHotCache(): HotCacheStore | undefined {
  return activeHotCache && !activeHotCache.isClosed ? activeHotCache : undefined;
}

/** Flush durable cursors/gaps to gateway.db and close all HotCache SQLite chunk handles. */
export async function stopGatewayHotCache(): Promise<void> {
  const pending = sharedHotCache;
  sharedHotCache = undefined;
  activeHotCache = undefined;
  if (!pending) return;
  const run = (async () => {
    const store = await pending.catch(() => undefined);
    await store?.close();
  })();
  closingHotCache = run;
  try {
    await run;
  } finally {
    if (closingHotCache === run) closingHotCache = undefined;
  }
}
