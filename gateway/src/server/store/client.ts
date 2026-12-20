import { lstatSync, readlinkSync, realpathSync } from "node:fs";
import { mkdir, stat } from "node:fs/promises";
import { homedir, userInfo } from "node:os";
import { dirname, isAbsolute, join, parse, resolve, sep } from "node:path";

import {
  createClient,
  LibsqlBatchError,
  LibsqlError,
  type Client,
  type InArgs,
  type InStatement,
  type Replicated,
  type ResultSet,
  type Transaction,
  type TransactionMode,
} from "@libsql/client";

import {
  GatewayStoreConfigError,
  gatewayStoreConfig,
  parseLocalGatewayStoreUrl,
  type GatewayStoreConfig,
  type ParsedLocalGatewayStoreUrl,
} from "./config";
import { migrateGatewayPluginDb, migrateGatewayStore } from "./migrations";
import { GatewayPluginDbClient, hasGatewayPluginDbToken } from "./pluginDbClient";
import { createPluginDbClientAdapter } from "./pluginDbClientAdapter";
import { ThreadClient } from "./threadClient";

let sharedStore: Promise<SerializedGatewayClient | Client> | undefined;

export interface GatewayStoreDeps {
  operatorHome?: string;
  ensureDir?: (dir: string) => Promise<unknown>;
}

const MAX_SYMLINK_EXPANSIONS = 40;

function splitPathSegments(relativePath: string): string[] {
  const parts = sep === "\\" ? relativePath.split(/[\\/]+/) : relativePath.split("/");
  return parts.filter((segment) => segment.length > 0);
}

/**
 * Resolve a filesystem pathname in true POSIX left-to-right component order, expanding symlinks
 * before applying subsequent `..` segments (unlike `path.resolve` or JS `fs.realpathSync`,
 * which lexically collapse `..` first). Canonicalizes existing ancestors of absent target files
 * and fails closed on symlink loops, ambiguous `..` after absent components, or metadata errors.
 */
function canonicalizePathComponentOrder(rawPath: string, originalUrl: string): string {
  let current: string;
  let queue: string[];
  if (isAbsolute(rawPath)) {
    const root = parse(rawPath).root;
    current = root;
    queue = splitPathSegments(rawPath.slice(root.length));
  } else {
    try {
      current = realpathSync.native(process.cwd());
    } catch {
      throw new GatewayStoreConfigError(
        `unable to canonicalize working directory for Gateway store inside Vitest (${originalUrl})`,
      );
    }
    queue = splitPathSegments(rawPath);
  }

  let symlinkExpansions = 0;
  let nonexistentTail = false;

  while (queue.length > 0) {
    const segment = queue.shift()!;
    if (segment === ".") continue;
    if (segment === "..") {
      if (nonexistentTail) {
        throw new GatewayStoreConfigError(
          `refusing ambiguous parent traversal after non-existent directory component inside Vitest (${originalUrl})`,
        );
      }
      current = dirname(current);
      continue;
    }

    const next = join(current, segment);
    if (nonexistentTail) {
      current = next;
      continue;
    }

    let stat;
    try {
      stat = lstatSync(next);
    } catch (error) {
      if ((error as NodeJS.ErrnoException)?.code === "ENOENT") {
        nonexistentTail = true;
        current = next;
        continue;
      }
      throw new GatewayStoreConfigError(
        `unable to inspect Gateway store path inside Vitest (${originalUrl})`,
      );
    }

    if (stat.isSymbolicLink()) {
      symlinkExpansions += 1;
      if (symlinkExpansions > MAX_SYMLINK_EXPANSIONS) {
        throw new GatewayStoreConfigError(
          `refusing Gateway store path exceeding symlink resolution limit inside Vitest (${originalUrl})`,
        );
      }
      let linkTarget: string;
      try {
        linkTarget = readlinkSync(next);
      } catch {
        throw new GatewayStoreConfigError(
          `unable to read symlink in Gateway store path inside Vitest (${originalUrl})`,
        );
      }
      if (isAbsolute(linkTarget)) {
        const targetRoot = parse(linkTarget).root;
        current = targetRoot;
        queue = [...splitPathSegments(linkTarget.slice(targetRoot.length)), ...queue];
      } else {
        queue = [...splitPathSegments(linkTarget), ...queue];
      }
      continue;
    }

    if (!stat.isDirectory() && queue.length > 0) {
      throw new GatewayStoreConfigError(
        `refusing non-directory traversal in Gateway store path inside Vitest (${originalUrl})`,
      );
    }
    current = next;
  }

  return current;
}

function isWithinDir(target: string, root: string): boolean {
  return target === root || target.startsWith(root.endsWith(sep) ? root : `${root}${sep}`);
}

function operatorLiveHome(): string {
  try {
    return userInfo().homedir || homedir();
  } catch {
    return homedir();
  }
}

/**
 * Hard test-isolation fence: Vitest processes must never open, create, or migrate a
 * Gateway database under the operator's live `~/.nexus` directory. Uses the exact
 * single-pass driver-equivalent URL parser and POSIX left-to-right symlink resolution
 * so guard, mkdir, and OS/driver agree on the exact opened path.
 */
function resolveAndGuardStoreUrl(
  url: string,
  env: NodeJS.ProcessEnv = process.env,
  home: string = operatorLiveHome(),
): ParsedLocalGatewayStoreUrl {
  const parsed = parseLocalGatewayStoreUrl(url);
  if (!env.VITEST || parsed.kind === "memory") return parsed;
  const rawLiveDir = join(home, ".nexus");
  const liveDir = resolve(rawLiveDir);
  const lexicalTarget = resolve(parsed.path);
  if (isWithinDir(lexicalTarget, liveDir)) {
    throw new GatewayStoreConfigError(
      `refusing to open Gateway store under live ${liveDir} inside Vitest (${url}); set NEXUS_HOME or NEXUS_GATEWAY_DB to a temp path`,
    );
  }
  const realLiveDir = canonicalizePathComponentOrder(rawLiveDir, rawLiveDir);
  const realTarget = canonicalizePathComponentOrder(parsed.path, url);
  if (isWithinDir(realTarget, realLiveDir)) {
    throw new GatewayStoreConfigError(
      `refusing to open Gateway store resolving under live ${realLiveDir} inside Vitest (${url}); set NEXUS_HOME or NEXUS_GATEWAY_DB to a temp path`,
    );
  }
  return { kind: "file", path: realTarget };
}

/** Open a local Gateway store, configure SQLite for one writer, and apply migrations. */
export async function createGatewayStore(
  config: GatewayStoreConfig,
  open: (config: GatewayStoreConfig) => Client = createClient,
  deps?: GatewayStoreDeps,
): Promise<SerializedGatewayClient> {
  const parsed = resolveAndGuardStoreUrl(config.url, process.env, deps?.operatorHome);
  if (parsed.kind === "file") {
    await ensureParentDirectory(parsed.path, deps?.ensureDir);
  }
  const db = open(config);
  try {
    await db.execute("PRAGMA busy_timeout = 5000");
    const autoVacuumCode = readPragmaInt(await db.execute("PRAGMA auto_vacuum"), "auto_vacuum");
    if (autoVacuumCode === 0) {
      const schemaCount = readPragmaInt(
        await db.execute("SELECT COUNT(*) AS count FROM sqlite_master"),
        "count",
      );
      if (schemaCount === 0) {
        await db.execute("PRAGMA auto_vacuum = INCREMENTAL");
        const updatedAutoVacuum = readPragmaInt(
          await db.execute("PRAGMA auto_vacuum"),
          "auto_vacuum",
        );
        if (updatedAutoVacuum === 0) {
          await db.execute("VACUUM");
        }
      }
    }
    await db.execute("PRAGMA journal_mode = WAL");
    await db.execute("PRAGMA synchronous = NORMAL");
    await migrateGatewayStore(db);
    return new SerializedGatewayClient(db);
  } catch (error) {
    db.close();
    if (db instanceof ThreadClient) await db.exited;
    throw error;
  }
}

export type SqliteAutoVacuumMode = "none" | "full" | "incremental";

export interface SqliteStorageMetrics {
  pageCount: number;
  pageSize: number;
  freelistCount: number;
  dbBytes: number;
  walBytes?: number | null;
  freelistBytes: number;
  autoVacuumCode: number;
  autoVacuum: SqliteAutoVacuumMode;
}

export function autoVacuumModeFromCode(code: number): SqliteAutoVacuumMode {
  if (code === 2) return "incremental";
  if (code === 1) return "full";
  return "none";
}

function readPragmaInt(result: ResultSet, column: string): number {
  const row = result.rows[0];
  if (!row) return 0;
  const raw = (row as Record<string, unknown>)[column] ?? row[0];
  const value = Number(raw ?? 0);
  return Number.isFinite(value) ? value : 0;
}

/**
 * Read SQLite header storage metrics in O(1) via PRAGMAs without scanning any
 * B-tree tables.
 */
export async function readSqliteStorageMetrics(
  db: Pick<Client, "execute">,
): Promise<SqliteStorageMetrics> {
  const [pageCountRes, pageSizeRes, freelistRes, autoVacuumRes, dbListRes] = await Promise.all([
    db.execute("PRAGMA page_count"),
    db.execute("PRAGMA page_size"),
    db.execute("PRAGMA freelist_count"),
    db.execute("PRAGMA auto_vacuum"),
    db.execute("PRAGMA database_list").catch(() => null),
  ]);
  const pageCount = Math.max(0, readPragmaInt(pageCountRes, "page_count"));
  const pageSize = Math.max(0, readPragmaInt(pageSizeRes, "page_size"));
  const freelistCount = Math.max(0, readPragmaInt(freelistRes, "freelist_count"));
  const autoVacuumCode = readPragmaInt(autoVacuumRes, "auto_vacuum");
  let walBytes: number | null = null;
  if (dbListRes?.rows) {
    for (const row of dbListRes.rows) {
      const rec = row as Record<string, unknown>;
      const name = String(rec.name ?? row[1] ?? "");
      const file = String(rec.file ?? row[2] ?? "").trim();
      if (name === "main" && file) {
        try {
          const st = await stat(`${file}-wal`);
          if (st.isFile()) walBytes = st.size;
        } catch {
          walBytes = null;
        }
        break;
      }
    }
  }
  return {
    pageCount,
    pageSize,
    freelistCount,
    dbBytes: pageCount * pageSize,
    walBytes,
    freelistBytes: freelistCount * pageSize,
    autoVacuumCode,
    autoVacuum: autoVacuumModeFromCode(autoVacuumCode),
  };
}

/**
 * Reclaim up to `pages` freelist pages when `auto_vacuum = INCREMENTAL` (`2`).
 * Must be executed outside any active transaction (autocommit).
 */
export async function runIncrementalVacuumBatch(
  db: Pick<Client, "execute"> & Partial<Pick<Client, "executeMultiple">>,
  pages: number,
): Promise<{ ran: boolean; reclaimedPages: number }> {
  const boundedPages = Math.max(1, Math.floor(pages));
  const autoVacuumCode = readPragmaInt(await db.execute("PRAGMA auto_vacuum"), "auto_vacuum");
  if (autoVacuumCode !== 2) {
    return { ran: false, reclaimedPages: 0 };
  }
  const beforeFreelist = Math.max(
    0,
    readPragmaInt(await db.execute("PRAGMA freelist_count"), "freelist_count"),
  );
  if (beforeFreelist === 0) {
    return { ran: false, reclaimedPages: 0 };
  }
  // `PRAGMA incremental_vacuum(N)` steps once per reclaimed page; `@libsql/client`'s
  // `execute()` invokes `stmt.run()` (reclaiming only 1 page and leaving an active cursor
  // that causes `SQLITE_LOCKED` on subsequent `wal_checkpoint`), whereas `executeMultiple()`
  // uses `sqlite3_exec` to step to completion and finalize cleanly.
  const vacuumSql = `PRAGMA incremental_vacuum(${boundedPages})`;
  if (typeof db.executeMultiple === "function") {
    await db.executeMultiple(vacuumSql);
  } else {
    await db.execute(vacuumSql);
  }
  const afterFreelist = Math.max(
    0,
    readPragmaInt(await db.execute("PRAGMA freelist_count"), "freelist_count"),
  );
  return {
    ran: true,
    reclaimedPages: Math.max(0, beforeFreelist - afterFreelist),
  };
}

/** Return the sole process-wide Gateway database client. */
export function getGatewayStore(
  env: NodeJS.ProcessEnv = process.env,
  deps?: GatewayStoreDeps & { open?: (config: GatewayStoreConfig) => Client },
): Promise<Client> {
  if (!sharedStore) {
    if (!deps?.open && hasGatewayPluginDbToken(env)) {
      const pluginDb = new GatewayPluginDbClient({
        pluginToken: env.NEXUS_PLUGIN_DB_TOKEN,
        nexusHome: env.NEXUS_HOME,
      });
      const pending = (async (): Promise<Client> => {
        await migrateGatewayPluginDb(pluginDb);
        return createPluginDbClientAdapter(pluginDb);
      })();
      pending.catch(() => {
        if (sharedStore === pending) sharedStore = undefined;
      });
      sharedStore = pending;
    } else {
      const config = gatewayStoreConfig(env);
      resolveAndGuardStoreUrl(config.url, process.env, deps?.operatorHome);
      const open = deps?.open ?? ((c: GatewayStoreConfig) => new ThreadClient(c));
      sharedStore = createGatewayStore(config, open, deps);
    }
  }
  return sharedStore;
}

/** Close the process-wide store during Gateway shutdown or hot reload. */
export async function closeGatewayStore(): Promise<void> {
  const pending = sharedStore;
  sharedStore = undefined;
  if (!pending) return;
  const db = await pending;
  if (db instanceof SerializedGatewayClient) {
    await db.closeAndJoin();
  } else {
    db.close();
  }
}

async function ensureParentDirectory(
  filePath: string,
  ensureDir: (dir: string) => Promise<unknown> = (dir) => mkdir(dir, { recursive: true }),
): Promise<void> {
  await ensureDir(dirname(filePath));
}

/**
 * Keep the process's logical SQLite connections behind one async boundary.
 *
 * The local libSQL client detaches the connection used by an interactive
 * transaction and lazily opens another for concurrent client calls. SQLite's
 * busy wait is synchronous, so letting that second connection contend with a
 * transaction held by this same event loop can prevent the holder from ever
 * reaching commit. Queueing here leaves the event loop free and keeps the sole
 * Gateway writer deterministic.
 */
class SerializedGatewayClient implements Client {
  readonly #gate = new AsyncSerialGate();
  #poisoned?: LibsqlError;

  constructor(private readonly client: Client) {}

  #poison(cause: unknown): void {
    if (!this.#poisoned) {
      this.#poisoned = new LibsqlError(
        "Gateway store connection retired after unproved transaction cleanup",
        "CLIENT_CLOSED",
        undefined,
        undefined,
        cause instanceof Error ? cause : undefined,
      );
    }
    try {
      this.client.close();
    } catch {
      // Best-effort close; `#poisoned` already permanently fences this handle.
    }
  }

  #assertUsable(): void {
    if (this.#poisoned) throw this.#poisoned;
  }

  execute(stmt: InStatement): Promise<ResultSet>;
  execute(sql: string, args?: InArgs): Promise<ResultSet>;
  execute(stmt: InStatement, args?: InArgs): Promise<ResultSet> {
    return this.#gate.run(() => {
      this.#assertUsable();
      return typeof stmt === "string"
        ? this.client.execute(stmt, args)
        : this.client.execute(stmt);
    });
  }

  batch(
    stmts: Array<InStatement | [string, InArgs?]>,
    mode?: TransactionMode,
  ): Promise<Array<ResultSet>> {
    return this.#gate.run(() => {
      this.#assertUsable();
      return this.client.batch(stmts, mode);
    });
  }

  migrate(stmts: InStatement[]): Promise<ResultSet[]> {
    return this.#gate.run(() => {
      this.#assertUsable();
      return this.client.migrate(stmts);
    });
  }

  async transaction(mode?: TransactionMode): Promise<Transaction> {
    const beginSql = beginSqlForMode(mode);
    const release = await this.#gate.acquire();
    let begun = false;
    try {
      this.#assertUsable();
      await this.client.execute(beginSql);
      begun = true;
      await this.client.execute(`SAVEPOINT ${TRANSACTION_GUARD_SAVEPOINT}`);
      return createSerializedTransaction(
        this.client,
        release,
        (cause) => this.#poison(cause),
      );
    } catch (error) {
      if (begun) {
        try {
          await rollbackQuietly(this.client);
        } catch (cleanupError) {
          this.#poison(cleanupError);
        }
      }
      release();
      throw error;
    }
  }

  executeMultiple(sql: string): Promise<void> {
    return this.#gate.run(() => {
      this.#assertUsable();
      return this.client.executeMultiple(sql);
    });
  }

  sync(): Promise<Replicated> {
    return this.#gate.run(() => {
      this.#assertUsable();
      return this.client.sync();
    });
  }

  close(): void {
    this.client.close();
  }

  async closeAndJoin(): Promise<void> {
    await this.#gate.run(async () => {
      this.close();
      if (this.client instanceof ThreadClient) await this.client.exited;
    });
  }

  reconnect(): void {
    this.client.reconnect();
    this.#poisoned = undefined;
  }

  get closed(): boolean {
    return Boolean(this.#poisoned) || this.client.closed;
  }

  get protocol(): string {
    return this.client.protocol;
  }
}

export function isSerializedGatewayClient(client: unknown): boolean {
  return client instanceof SerializedGatewayClient;
}

export class AsyncSerialGate {
  #tail = Promise.resolve();

  async acquire(): Promise<() => void> {
    let releaseTurn!: () => void;
    const turn = new Promise<void>((resolve) => {
      releaseTurn = resolve;
    });
    const previous = this.#tail;
    this.#tail = previous.then(() => turn);
    await previous;

    let released = false;
    return () => {
      if (released) return;
      released = true;
      releaseTurn();
    };
  }

  async run<T>(operation: () => Promise<T>): Promise<T> {
    const release = await this.acquire();
    try {
      return await operation();
    } finally {
      release();
    }
  }
}

const TRANSACTION_GUARD_SAVEPOINT = "_gw_tx_guard";
const TRANSACTION_END_SQL_RE = /\b(?:rollback|commit|end)\b/i;

function beginSqlForMode(mode: TransactionMode = "write"): string {
  if (mode === "write") return "BEGIN IMMEDIATE";
  if (mode === "read") return "BEGIN TRANSACTION READONLY";
  if (mode === "deferred") return "BEGIN DEFERRED";
  throw new RangeError(
    'Unknown transaction mode, supported values are "write", "read" and "deferred"',
  );
}

function isNoActiveTransactionError(error: unknown): boolean {
  const message = error instanceof Error ? error.message : String(error ?? "");
  return /no transaction is active/i.test(message);
}

function isClientClosedError(error: unknown): boolean {
  if (error && typeof error === "object" && "code" in error && error.code === "CLIENT_CLOSED") {
    return true;
  }
  const message = error instanceof Error ? error.message : String(error ?? "");
  return /client is closed|worker exited/i.test(message);
}

async function rollbackQuietly(client: Client): Promise<void> {
  if (client.closed) return;
  try {
    await client.execute("ROLLBACK");
  } catch (error) {
    if (isNoActiveTransactionError(error) || isClientClosedError(error)) return;
    throw error;
  }
}

function isLibsqlErrorLike(error: unknown): error is Error & {
  code: string;
  extendedCode?: string;
  rawCode?: number;
  cause?: unknown;
} {
  if (error instanceof LibsqlError) return true;
  if (!(error instanceof Error)) return false;
  const code = (error as Error & { code?: unknown }).code;
  return typeof code === "string" && code.length > 0;
}

/**
 * Run an interactive transaction directly on the sole serialized connection via
 * explicit BEGIN / COMMIT / ROLLBACK instead of `@libsql/client`'s
 * `Sqlite3Client.transaction()`.
 *
 * `@libsql/client`'s `Sqlite3Client.transaction()` detaches `#db` into a
 * `Sqlite3Transaction` whose `commit()` / `rollback()` / `close()` never close
 * the native `libsql.Database` handle, leaking `gateway.db` FDs and SQLite
 * page caches on every transaction while resetting PRAGMAs on each replacement
 * handle. Because `SerializedGatewayClient` already serializes every operation
 * behind `AsyncSerialGate`, running explicit SQL transaction statements on the
 * single underlying client keeps one handle open with stable PRAGMAs and zero
 * FD growth.
 */
function createSerializedTransaction(
  client: Client,
  releaseGate: () => void,
  poisonConnection: (cause: unknown) => void,
): Transaction {
  let isClosed = false;
  let aborted = false;
  let released = false;
  let txTail: Promise<void> = Promise.resolve();

  const release = () => {
    if (released) return;
    released = true;
    releaseGate();
  };

  const enqueue = <T>(run: () => Promise<T>): Promise<T> => {
    const next = txTail.then(run, run);
    txTail = next.then(
      () => undefined,
      () => undefined,
    );
    return next;
  };

  const assertNotAborted = () => {
    if (aborted) {
      throw new LibsqlError("The transaction is closed", "TRANSACTION_CLOSED");
    }
  };

  const rollbackOrPoison = async (): Promise<void> => {
    try {
      await rollbackQuietly(client);
    } catch (cleanupError) {
      poisonConnection(cleanupError);
    }
  };

  /**
   * Verify with SQLite itself that the transaction is still open after a
   * statement error (e.g., `SQLITE_FULL`, `SQLITE_IOERR`, `ON CONFLICT ROLLBACK`)
   * or explicit transaction-ending SQL. `RELEASE SAVEPOINT` never starts a new
   * transaction when none is active: it throws `no such savepoint` immediately
   * if SQLite rolled back the transaction, letting us retire the wrapper and
   * reject any queued writes before they can autocommit on the shared handle.
   * If neither the probe nor `ROLLBACK` can prove the handle is clear, retire
   * and poison the shared connection before releasing the gate.
   */
  const verifyEngineTransactionAlive = async (): Promise<void> => {
    if (aborted) return;
    try {
      await client.execute(`RELEASE SAVEPOINT ${TRANSACTION_GUARD_SAVEPOINT}`);
      await client.execute(`SAVEPOINT ${TRANSACTION_GUARD_SAVEPOINT}`);
    } catch {
      await rollbackOrPoison();
      isClosed = true;
      aborted = true;
      release();
    }
  };

  const runOperation = <T>(run: () => Promise<T>): Promise<T> => {
    if (isClosed) {
      return Promise.reject(
        new LibsqlError("The transaction is closed", "TRANSACTION_CLOSED"),
      );
    }
    return enqueue(async () => {
      assertNotAborted();
      return await run();
    });
  };

  const executeOne = (stmt: InStatement, args?: InArgs): Promise<ResultSet> =>
    typeof stmt === "string"
      ? client.execute(stmt, args)
      : client.execute(stmt);

  return {
    execute(stmt: InStatement, args?: InArgs): Promise<ResultSet> {
      return runOperation(async () => {
        try {
          const result = await executeOne(stmt, args);
          const sql = typeof stmt === "string" ? stmt : stmt.sql;
          if (TRANSACTION_END_SQL_RE.test(sql)) {
            await verifyEngineTransactionAlive();
          }
          return result;
        } catch (error) {
          await verifyEngineTransactionAlive();
          throw error;
        }
      });
    },
    batch(stmts: Array<InStatement | [string, InArgs?]>): Promise<ResultSet[]> {
      return runOperation(async () => {
        const results: ResultSet[] = [];
        for (let i = 0; i < stmts.length; i += 1) {
          try {
            assertNotAborted();
            const raw = stmts[i]!;
            const normalized: InStatement = Array.isArray(raw)
              ? { sql: raw[0], args: raw[1] ?? [] }
              : raw;
            const result = await client.execute(normalized);
            const sql = typeof normalized === "string" ? normalized : normalized.sql;
            if (TRANSACTION_END_SQL_RE.test(sql)) {
              await verifyEngineTransactionAlive();
            }
            results.push(result);
          } catch (error) {
            await verifyEngineTransactionAlive();
            if (error instanceof LibsqlBatchError) throw error;
            if (isLibsqlErrorLike(error)) {
              throw new LibsqlBatchError(
                error.message,
                i,
                error.code,
                error.extendedCode,
                error.rawCode,
                error.cause instanceof Error ? error.cause : undefined,
              );
            }
            throw error;
          }
        }
        return results;
      });
    },
    executeMultiple(_sql: string): Promise<void> {
      return Promise.reject(
        new LibsqlError(
          "executeMultiple is not supported inside a serialized Gateway transaction",
          "SQLITE_MISUSE",
        ),
      );
    },
    commit(): Promise<void> {
      if (isClosed) {
        return Promise.reject(
          new LibsqlError("The transaction is closed", "TRANSACTION_CLOSED"),
        );
      }
      isClosed = true;
      return enqueue(async () => {
        assertNotAborted();
        try {
          await client.execute("COMMIT");
        } catch (error) {
          await rollbackOrPoison();
          aborted = true;
          throw error;
        } finally {
          release();
        }
      });
    },
    rollback(): Promise<void> {
      if (client.closed) {
        isClosed = true;
        aborted = true;
        release();
        return Promise.resolve();
      }
      if (isClosed) {
        return Promise.reject(
          new LibsqlError("The transaction is closed", "TRANSACTION_CLOSED"),
        );
      }
      isClosed = true;
      aborted = true;
      return enqueue(async () => {
        try {
          await rollbackQuietly(client);
        } catch (error) {
          poisonConnection(error);
          throw error;
        } finally {
          release();
        }
      });
    },
    close(): void {
      if (isClosed) return;
      isClosed = true;
      aborted = true;
      void enqueue(async () => {
        try {
          await rollbackOrPoison();
        } finally {
          release();
        }
      });
    },
    get closed(): boolean {
      return isClosed || client.closed;
    },
  };
}
