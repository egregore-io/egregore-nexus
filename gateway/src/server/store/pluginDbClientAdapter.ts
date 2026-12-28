/**
 * T-1868 Path A: `@libsql/client`-compatible adapter over `GatewayPluginDbClient`.
 *
 * Bridges Gateway domain modules (which accept `db: Client` / `SqlExecutor`) onto the
 * authoritative daemon `plugin.db.{query,execute,batch}` IPC surface against `nexus.db`
 * with zero direct `gateway.db` file opens.
 */

import { readdirSync } from "node:fs";
import { join, resolve } from "node:path";
import type {
  Client,
  InArgs,
  InStatement,
  ResultSet,
  Row,
  Transaction,
  TransactionMode,
  Value,
} from "@libsql/client";
import type { DaemonIpcCallOptions } from "../daemon/ipc";
import {
  GatewayPluginDbClient,
  type PluginQueryResult,
  type PluginSqlParam,
  type PluginSqlStatement,
} from "./pluginDbClient";
import { resolveConfiguredGatewayStreamDbFile } from "./streamDb";

const READ_ONLY_SQL_RE = /^\s*(?:select|with|explain|values)\b/i;

function normalizeStatement(stmt: InStatement, positionalArgs?: InArgs): {
  sql: string;
  args: PluginSqlParam[];
} {
  const sql = typeof stmt === "string" ? stmt : stmt.sql;
  const rawArgs = typeof stmt === "string" ? positionalArgs : stmt.args;
  if (rawArgs === undefined || rawArgs === null) {
    return { sql, args: [] };
  }
  if (!Array.isArray(rawArgs)) {
    throw new Error("PluginDbClientAdapter requires positional SQL arguments (named parameters are unsupported)");
  }
  const args: PluginSqlParam[] = rawArgs.map(toPluginSqlParam);
  return { sql, args };
}

function toPluginSqlParam(value: unknown): PluginSqlParam {
  if (value === null || value === undefined) return null;
  if (typeof value === "boolean") return value ? 1 : 0;
  if (typeof value === "number") return value;
  if (typeof value === "bigint") {
    if (value < BigInt(Number.MIN_SAFE_INTEGER) || value > BigInt(Number.MAX_SAFE_INTEGER)) {
      throw new RangeError(`BigInt SQL parameter ${value.toString()} exceeds safe integer range`);
    }
    return Number(value);
  }
  if (typeof value === "string") return value;
  if (value instanceof Uint8Array) return value;
  if (value instanceof ArrayBuffer) return new Uint8Array(value);
  if (ArrayBuffer.isView(value)) {
    return new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
  }
  throw new TypeError(`Unsupported SQL parameter type for plugin.db IPC: ${typeof value}`);
}

function toRow(columns: string[], values: unknown[]): Row {
  const row: Record<string | number, Value> = {};
  for (let i = 0; i < columns.length; i += 1) {
    const val = (values[i] ?? null) as Value;
    row[i] = val;
    row[columns[i]!] = val;
  }
  Object.defineProperty(row, "length", {
    value: columns.length,
    enumerable: false,
    configurable: false,
    writable: false,
  });
  return row as unknown as Row;
}

function queryResultToResultSet(res: PluginQueryResult): ResultSet {
  const columns = res.columns;
  const columnTypes = columns.map(() => "");
  const rows = res.rows.map((values) => toRow(columns, values));
  return {
    columns,
    columnTypes,
    rows,
    rowsAffected: 0,
    lastInsertRowid: undefined,
    toJSON() {
      return {
        columns,
        columnTypes,
        rows: res.rows,
        rowsAffected: 0,
        lastInsertRowid: null,
      };
    },
  };
}

function executeResultToResultSet(rowsAffected: number): ResultSet {
  return {
    columns: [],
    columnTypes: [],
    rows: [],
    rowsAffected,
    lastInsertRowid: undefined,
    toJSON() {
      return {
        columns: [],
        columnTypes: [],
        rows: [],
        rowsAffected,
        lastInsertRowid: null,
      };
    },
  };
}

export const DEFAULT_PLUGIN_OWNER_LOCK_FILENAME = "gateway-processing-owner.lock";

export interface PluginDbClientAdapterOptions {
  callOptions?: DaemonIpcCallOptions;
  maxRows?: number;
  /** Authoritative `NEXUS_HOME` backing this adapter (for default owner lock + alias checks). */
  nexusHome?: string;
  /** Optional process environment snapshot used to resolve `NEXUS_STREAM_DB_PATH` at creation time. */
  env?: NodeJS.ProcessEnv;
  /** Additional known state DB file paths that must never be aliased by an owner lock file. */
  stateDbPaths?: readonly string[];
}

export interface PluginDbAdapterMetadata {
  readonly nexusHome: string | null;
  readonly defaultOwnerLockPath: string | null;
  readonly stateDbPaths: readonly string[];
}

/**
 * Wraps a `GatewayPluginDbClient` as a `@libsql/client` `Client`.
 *
 * - Read statements (`SELECT`/`WITH`) dispatch to `plugin.db.query`.
 * - Write statements dispatch to `plugin.db.execute`.
 * - `batch()` dispatches atomically to `plugin.db.batch` (one daemon transaction).
 * - `transaction()` buffers writes and commits them atomically via `plugin.db.batch`;
 *   rollback discards buffered writes without touching `nexus.db`.
 */
const pluginDbAdapterMetadata = new WeakMap<Client, PluginDbAdapterMetadata>();
const RAW_CLIENT_SYMBOL = Symbol.for("nexus.gateway.projectionRawClient");

/**
 * Returns adapter metadata (`nexusHome`, default dedicated owner lock path, and known state DB
 * paths for symlink/inode-alias checks) when `client` (or its wrapped inner client) was created
 * by `createPluginDbClientAdapter`, or `null` otherwise.
 */
export function getPluginDbAdapterMetadata(client: unknown): PluginDbAdapterMetadata | null {
  let current: unknown = client;
  const seen = new Set<unknown>();
  while (current && typeof current === "object" && !seen.has(current)) {
    const meta = pluginDbAdapterMetadata.get(current as Client);
    if (meta) return meta;
    seen.add(current);
    if (RAW_CLIENT_SYMBOL in current) {
      current = (current as Record<symbol, unknown>)[RAW_CLIENT_SYMBOL];
      continue;
    }
    break;
  }
  return null;
}

/** Returns true when `client` (or its wrapped inner client) was created by `createPluginDbClientAdapter`. */
export function isPluginDbClientAdapter(client: unknown): boolean {
  return getPluginDbAdapterMetadata(client) !== null;
}

function buildAdapterMetadata(
  pluginDb: GatewayPluginDbClient,
  options: PluginDbClientAdapterOptions,
): PluginDbAdapterMetadata {
  const rawHome =
    options.nexusHome?.trim()
    || (typeof (pluginDb as { configuredNexusHome?: unknown }).configuredNexusHome === "string"
      ? (pluginDb as { configuredNexusHome: string }).configuredNexusHome.trim()
      : "");
  const statePaths = new Set<string>();
  let nexusHome: string | null = null;
  let defaultOwnerLockPath: string | null = null;
  const DB_EXT = "." + "db";
  const STATE_DB_FILE_RE = /\.(?:db|sqlite3?)$/i;
  if (rawHome) {
    nexusHome = resolve(rawHome);
    defaultOwnerLockPath = join(nexusHome, "gateway", DEFAULT_PLUGIN_OWNER_LOCK_FILENAME);
    // Refuse aliasing any Core, legacy Gateway, or disposable stream SQLite file (whether or not
    // it already exists on disk) plus any existing SQLite file in nexusHome / gateway dirs.
    statePaths.add(join(nexusHome, `nexus${DB_EXT}`));
    statePaths.add(join(nexusHome, `transport${DB_EXT}`));
    statePaths.add(join(nexusHome, `gateway${DB_EXT}`));
    statePaths.add(join(nexusHome, "gateway", `gateway${DB_EXT}`));
    statePaths.add(join(nexusHome, "gateway", "stream.db"));
    statePaths.add(join(nexusHome, "gateway-plugin", "stream.db"));
    for (const dir of [nexusHome, join(nexusHome, "gateway"), join(nexusHome, "gateway-plugin")]) {
      try {
        for (const entry of readdirSync(dir, { withFileTypes: true })) {
          if (STATE_DB_FILE_RE.test(entry.name)) {
            statePaths.add(join(dir, entry.name));
          }
        }
      } catch {
        // Directory may not exist yet.
      }
    }
  }
  for (const extra of options.stateDbPaths ?? []) {
    const trimmed = extra?.trim();
    if (trimmed) statePaths.add(resolve(trimmed));
  }
  const streamEnv = options.env ?? (nexusHome ? process.env : undefined);
  if (streamEnv) {
    const configuredStream = resolveConfiguredGatewayStreamDbFile(streamEnv, {
      nexusHomeFallback: nexusHome,
      requireExplicitOrHome: true,
    });
    if (configuredStream) {
      statePaths.add(configuredStream);
    }
  }
  return {
    nexusHome,
    defaultOwnerLockPath,
    stateDbPaths: Object.freeze([...statePaths]),
  };
}

/**
 * Collect all authoritative state-DB paths guarded against owner-lock aliasing for a
 * `PluginDbClientAdapter`, merging adapter creation-time paths with any configured
 * `NEXUS_STREAM_DB_PATH` / `NEXUS_HOME` resolved from `env` (so custom stream.db locations
 * outside `nexusHome` are always protected for direct, symlink, and hardlink aliases).
 */
export function collectConfiguredAdapterStateDbPaths(
  adapterMeta: PluginDbAdapterMetadata,
  env: NodeJS.ProcessEnv = process.env,
): string[] {
  const paths = new Set<string>(adapterMeta.stateDbPaths);
  const configuredStream = resolveConfiguredGatewayStreamDbFile(env, {
    nexusHomeFallback: adapterMeta.nexusHome,
    requireExplicitOrHome: true,
  });
  if (configuredStream) {
    paths.add(configuredStream);
  }
  const rawExplicit = env.NEXUS_STREAM_DB_PATH?.trim();
  if (rawExplicit && rawExplicit !== ":memory:" && !rawExplicit.startsWith("file::memory:")) {
    const stripped = rawExplicit.startsWith("file:") ? rawExplicit.slice("file:".length) : rawExplicit;
    if (stripped) paths.add(resolve(stripped));
  }
  return [...paths];
}

export function createPluginDbClientAdapter(
  pluginDb: GatewayPluginDbClient,
  options: PluginDbClientAdapterOptions = {},
): Client {
  let closed = false;

  const assertOpen = () => {
    if (closed) throw new Error("PluginDbClientAdapter is closed");
  };

  const runExecute = async (stmt: InStatement, positionalArgs?: InArgs): Promise<ResultSet> => {
    assertOpen();
    const { sql, args } = normalizeStatement(stmt, positionalArgs);
    if (READ_ONLY_SQL_RE.test(sql)) {
      const res = await pluginDb.query(sql, args, {
        ...options.callOptions,
        maxRows: options.maxRows,
      });
      return queryResultToResultSet(res);
    }
    const res = await pluginDb.execute(sql, args, options.callOptions);
    return executeResultToResultSet(res.totalChanges);
  };

  const runBatch = async (
    stmts: Array<InStatement | [string, InArgs?]>,
    _mode?: TransactionMode,
  ): Promise<ResultSet[]> => {
    assertOpen();
    const normalized = stmts.map((entry) =>
      Array.isArray(entry)
        ? normalizeStatement(entry[0], entry[1])
        : normalizeStatement(entry),
    );
    if (normalized.length === 0) return [];
    const allReads = normalized.every((s) => READ_ONLY_SQL_RE.test(s.sql));
    if (allReads) {
      const out: ResultSet[] = [];
      for (const s of normalized) {
        const res = await pluginDb.query(s.sql, s.args, {
          ...options.callOptions,
          maxRows: options.maxRows,
        });
        out.push(queryResultToResultSet(res));
      }
      return out;
    }
    const steps: PluginSqlStatement[] = normalized.map((s) => ({
      sql: s.sql,
      params: s.args,
    }));
    const batchRes = await pluginDb.batch(steps, "normal", options.callOptions);
    return batchRes.statementChanges.map((changes) => executeResultToResultSet(changes));
  };

  const openTransaction = async (mode: TransactionMode = "deferred"): Promise<Transaction> => {
    assertOpen();
    let txClosed = false;
    const bufferedWrites: PluginSqlStatement[] = [];
    const assertTxOpen = () => {
      assertOpen();
      if (txClosed) {
        throw Object.assign(
          new Error("PluginDbClientAdapter transaction is already closed"),
          { code: "PLUGIN_DB_TX_CLOSED" },
        );
      }
    };

    const tx: Transaction = {
      get closed() {
        return txClosed || closed;
      },
      async execute(stmt: InStatement, positionalArgs?: InArgs): Promise<ResultSet> {
        assertTxOpen();
        const { sql, args } = normalizeStatement(stmt, positionalArgs);
        if (READ_ONLY_SQL_RE.test(sql)) {
          if (bufferedWrites.length > 0) {
            throw Object.assign(
              new Error(
                "PluginDbClientAdapter transaction cannot interleave SELECT after uncommitted writes; use atomic batch() or commit first",
              ),
              { code: "PLUGIN_DB_TX_INTERLEAVED_READ" },
            );
          }
          const res = await pluginDb.query(sql, args, {
            ...options.callOptions,
            maxRows: options.maxRows,
          });
          return queryResultToResultSet(res);
        }
        if (mode === "read") {
          throw Object.assign(
            new Error("PluginDbClientAdapter read transaction refuses write statement"),
            { code: "PLUGIN_DB_TX_READONLY_WRITE" },
          );
        }
        bufferedWrites.push({ sql, params: args });
        return executeResultToResultSet(1);
      },
      async batch(stmts: InStatement[]): Promise<ResultSet[]> {
        assertTxOpen();
        const out: ResultSet[] = [];
        for (const s of stmts) {
          out.push(await tx.execute(s));
        }
        return out;
      },
      async executeMultiple(_sql: string): Promise<void> {
        throw new Error("PluginDbClientAdapter does not support executeMultiple; use batch()");
      },
      async commit(): Promise<void> {
        assertTxOpen();
        txClosed = true;
        if (bufferedWrites.length === 0) return;
        const steps = bufferedWrites.splice(0, bufferedWrites.length);
        await pluginDb.batch(steps, "normal", options.callOptions);
      },
      async rollback(): Promise<void> {
        bufferedWrites.length = 0;
        txClosed = true;
      },
      close(): void {
        bufferedWrites.length = 0;
        txClosed = true;
      },
    };
    return tx;
  };

  const client: Client = {
    protocol: "file",
    get closed() {
      return closed;
    },
    execute: runExecute as Client["execute"],
    batch: runBatch as Client["batch"],
    transaction: openTransaction,
    async executeMultiple(_sql: string): Promise<void> {
      throw new Error("PluginDbClientAdapter does not support executeMultiple; use batch()");
    },
    async migrate(_stmts: InStatement[]): Promise<ResultSet[]> {
      throw new Error("PluginDbClientAdapter does not support migrate(); use batch()");
    },
    async sync() {
      return undefined;
    },
    async reconnect() {
      assertOpen();
    },
    close() {
      closed = true;
    },
  };

  pluginDbAdapterMetadata.set(client, buildAdapterMetadata(pluginDb, options));
  return client;
}
