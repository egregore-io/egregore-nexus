/**
 * T-1868 Slice 2a: Daemon plugin-db IPC client & repository seam for Gateway durable storage.
 *
 * Routes Gateway durable `gateway_*` reads/writes and shared-view queries strictly through the
 * Nexus daemon's `plugin.db.{query,execute,batch,tables}` IPC over `daemon-ipc-endpoint.json`,
 * obeying the daemon's SQLite authorizer and writer queue with zero direct `nexus.db` file opens.
 */

import {
  callDaemonQuery,
  DaemonIpcError,
  GATEWAY_SERVICE_IPC_CALLER,
  type DaemonIpcCallOptions,
} from "../daemon/ipc";
import {
  assertGatewaySharedView,
  type GatewayConsumedSharedView,
} from "./gatewayDurableTables";

export const PLUGIN_CREDENTIAL_PREFIX = "nx_plg_" as const;
export const DEFAULT_PLUGIN_DB_TIMEOUT_MS = 10_000;
export const DEFAULT_MAX_QUERY_ROWS = 1_000;

export type PluginSqlParam = string | number | boolean | null | Uint8Array;

export interface PluginSqlStatement {
  sql: string;
  params?: readonly PluginSqlParam[];
}

export type PluginBatchMode = "normal" | "migration";

export interface PluginQueryResult {
  columns: string[];
  rows: unknown[][];
  truncated: boolean;
}

export interface PluginBatchResult {
  totalChanges: number;
  statementChanges: number[];
  elapsedMs: number;
}

export interface PluginTableInfo {
  name: string;
  kind: string;
  access: string;
}

export interface PluginAuthorizerDenial {
  action?: string;
  target?: string;
  reason?: string;
}

export type GatewayPluginDbErrorKind =
  | "unauthorized"
  | "invalid"
  | "authorizer_denied"
  | "rate_limited"
  | "resource_exhausted"
  | "timeout"
  | "transport"
  | "store";

export class GatewayPluginDbError extends Error {
  readonly kind: GatewayPluginDbErrorKind;
  readonly rpcCode?: number;
  readonly denials?: PluginAuthorizerDenial[];

  constructor(
    kind: GatewayPluginDbErrorKind,
    message: string,
    opts?: { rpcCode?: number; denials?: PluginAuthorizerDenial[]; cause?: unknown },
  ) {
    super(message, opts?.cause !== undefined ? { cause: opts.cause } : undefined);
    this.name = "GatewayPluginDbError";
    this.kind = kind;
    this.rpcCode = opts?.rpcCode;
    this.denials = opts?.denials;
  }
}

export interface GatewayPluginDbClientOptions {
  /** Boot-scoped `nx_plg_*` credential minted by the daemon for the Gateway plugin. */
  pluginToken?: string;
  /** Optional explicit `$NEXUS_HOME` override (defaults to `process.env.NEXUS_HOME` or `~/.nexus`). */
  nexusHome?: string;
  /** Default IPC timeout in milliseconds (defaults to 10_000). */
  timeoutMs?: number;
}

const FORBIDDEN_SQL_KEYWORD_RE =
  /\b(ATTACH|DETACH|PRAGMA|SAVEPOINT|RELEASE|VACUUM|LOAD_EXTENSION|FTS3_TOKENIZER)\b/i;
const FORBIDDEN_TXN_START_RE = /^\s*(BEGIN|COMMIT|END|ROLLBACK)\b/i;

/**
 * Strip single- and double-quoted SQL literals and SQL comments so client-side portable-SQL
 * checks never false-positive on data literals while still catching multi-statement injection.
 */
function stripSqlLiteralsAndComments(sql: string): string {
  let out = "";
  let i = 0;
  while (i < sql.length) {
    const ch = sql[i];
    const next = sql[i + 1];
    // Single-line comment `-- ...`
    if (ch === "-" && next === "-") {
      i += 2;
      while (i < sql.length && sql[i] !== "\n") i += 1;
      out += " ";
      continue;
    }
    // Block comment `/* ... */`
    if (ch === "/" && next === "*") {
      i += 2;
      while (i < sql.length && !(sql[i] === "*" && sql[i + 1] === "/")) i += 1;
      i += 2;
      out += " ";
      continue;
    }
    // Single-quoted string literal
    if (ch === "'") {
      i += 1;
      while (i < sql.length) {
        if (sql[i] === "'" && sql[i + 1] === "'") {
          i += 2;
          continue;
        }
        if (sql[i] === "'") {
          i += 1;
          break;
        }
        i += 1;
      }
      out += " '' ";
      continue;
    }
    out += ch;
    i += 1;
  }
  return out;
}

/**
 * Client-side portable-SQL guard matching the daemon's SQLite authorizer rules:
 * rejects empty SQL, multiple statements, explicit transaction controls, and forbidden pragmas/attaches.
 */
export function assertPortablePluginSql(rawSql: string): string {
  if (typeof rawSql !== "string") {
    throw new GatewayPluginDbError("invalid", "SQL statement must be a string");
  }
  const trimmed = rawSql.trim();
  if (!trimmed) {
    throw new GatewayPluginDbError("invalid", "SQL statement must not be empty");
  }
  const stripped = stripSqlLiteralsAndComments(trimmed).trim();
  const withoutTrailingSemi = stripped.endsWith(";")
    ? stripped.slice(0, -1).trim()
    : stripped;
  if (!withoutTrailingSemi) {
    throw new GatewayPluginDbError("invalid", "SQL statement must not be empty");
  }
  if (withoutTrailingSemi.includes(";")) {
    throw new GatewayPluginDbError(
      "invalid",
      "multi-statement SQL is forbidden; use plugin.db.batch instead",
    );
  }
  if (FORBIDDEN_TXN_START_RE.test(withoutTrailingSemi)) {
    throw new GatewayPluginDbError(
      "invalid",
      "explicit SQL transaction control is managed by plugin.db.batch",
    );
  }
  const forbidden = FORBIDDEN_SQL_KEYWORD_RE.exec(withoutTrailingSemi);
  if (forbidden) {
    throw new GatewayPluginDbError(
      "invalid",
      `forbidden non-portable SQL construct: ${(forbidden[1] ?? forbidden[0]).toUpperCase()}`,
    );
  }
  return trimmed;
}

function isUint8ArrayLike(value: unknown): value is Uint8Array {
  return (
    value instanceof Uint8Array ||
    Buffer.isBuffer(value) ||
    (ArrayBuffer.isView(value) && Object.prototype.toString.call(value) === "[object Uint8Array]")
  );
}

function encodeSqlParam(param: PluginSqlParam): unknown {
  if (isUint8ArrayLike(param)) {
    // Matches nexus-store plugin_db.rs SqlParam::from_json ({$blobBase64}, URL_SAFE_NO_PAD).
    return {
      $blobBase64: Buffer.from(param.buffer, param.byteOffset, param.byteLength).toString("base64url"),
    };
  }
  return param;
}

function decodeSqlCell(cell: unknown): unknown {
  if (cell !== null && typeof cell === "object" && !Array.isArray(cell)) {
    const obj = cell as Record<string, unknown>;
    const keys = Object.keys(obj);
    if (keys.length === 1 && keys[0] === "$blobBase64" && typeof obj.$blobBase64 === "string") {
      return new Uint8Array(Buffer.from(obj.$blobBase64, "base64url"));
    }
  }
  return cell;
}

function decodeSqlRows(rows: unknown): unknown[][] {
  if (!Array.isArray(rows)) return [];
  return rows.map((row) => (Array.isArray(row) ? row.map(decodeSqlCell) : []));
}

function encodeSqlParams(params?: readonly PluginSqlParam[]): unknown[] {
  if (!params || params.length === 0) return [];
  return params.map(encodeSqlParam);
}

function resolvePluginToken(explicit?: string): string {
  const raw = (explicit ?? process.env.NEXUS_PLUGIN_DB_TOKEN ?? "").trim();
  if (!raw || !raw.startsWith(PLUGIN_CREDENTIAL_PREFIX) || raw.length <= PLUGIN_CREDENTIAL_PREFIX.length) {
    throw new GatewayPluginDbError(
      "unauthorized",
      "missing or invalid boot-scoped plugin DB credential (expected nx_plg_*)",
    );
  }
  return raw;
}

function mapDaemonError(err: unknown): GatewayPluginDbError {
  if (err instanceof GatewayPluginDbError) return err;
  if (err instanceof DaemonIpcError) {
    const data =
      err.data && typeof err.data === "object"
        ? (err.data as Record<string, unknown>)
        : undefined;
    const dataKind = typeof data?.kind === "string" ? data.kind : undefined;
    if (dataKind === "authorizer_denied") {
      const denials = Array.isArray(data?.denials)
        ? (data.denials as PluginAuthorizerDenial[])
        : [];
      return new GatewayPluginDbError("authorizer_denied", err.message, {
        rpcCode: err.code,
        denials,
        cause: err,
      });
    }
    if (dataKind === "rate_limited") {
      return new GatewayPluginDbError("rate_limited", err.message, {
        rpcCode: err.code,
        cause: err,
      });
    }
    if (dataKind === "resource_exhausted") {
      return new GatewayPluginDbError("resource_exhausted", err.message, {
        rpcCode: err.code,
        cause: err,
      });
    }
    if (dataKind === "timeout") {
      return new GatewayPluginDbError("timeout", err.message, {
        rpcCode: err.code,
        cause: err,
      });
    }
    if (err.code === -32001) {
      return new GatewayPluginDbError("unauthorized", err.message, {
        rpcCode: err.code,
        cause: err,
      });
    }
    if (err.code === -32602) {
      return new GatewayPluginDbError("invalid", err.message, {
        rpcCode: err.code,
        cause: err,
      });
    }
    if (err.code === -32003) {
      return new GatewayPluginDbError("authorizer_denied", err.message, {
        rpcCode: err.code,
        cause: err,
      });
    }
    return new GatewayPluginDbError("store", err.message, {
      rpcCode: err.code,
      cause: err,
    });
  }
  const msg = err instanceof Error ? err.message : String(err);
  if (/timed out/i.test(msg)) {
    return new GatewayPluginDbError("timeout", msg, { cause: err });
  }
  return new GatewayPluginDbError("transport", msg, { cause: err });
}

/**
 * Daemon IPC client for Gateway's `gateway_*` durable tables and declared read-only shared views
 * inside `nexus.db`.
 */
export class GatewayPluginDbClient {
  private readonly pluginToken: string;
  private readonly nexusHome?: string;
  private readonly timeoutMs: number;

  constructor(opts: GatewayPluginDbClientOptions = {}) {
    this.pluginToken = resolvePluginToken(opts.pluginToken);
    this.nexusHome = opts.nexusHome;
    this.timeoutMs = opts.timeoutMs ?? DEFAULT_PLUGIN_DB_TIMEOUT_MS;
  }

  private ipcOpts(opts?: DaemonIpcCallOptions): DaemonIpcCallOptions {
    return {
      nexusHome: opts?.nexusHome ?? this.nexusHome,
      timeoutMs: opts?.timeoutMs ?? this.timeoutMs,
      requestId: opts?.requestId,
      signal: opts?.signal,
    };
  }

  /** Execute one read-only SQL query via `plugin.db.query`. */
  async query(
    sql: string,
    params?: readonly PluginSqlParam[],
    opts?: DaemonIpcCallOptions & { maxRows?: number },
  ): Promise<PluginQueryResult> {
    const checkedSql = assertPortablePluginSql(sql);
    const wireParams: Record<string, unknown> = {
      pluginToken: this.pluginToken,
      sql: checkedSql,
      params: encodeSqlParams(params),
    };
    if (opts?.maxRows !== undefined) {
      wireParams.maxRows = opts.maxRows;
    }
    try {
      const raw = (await callDaemonQuery(
        "plugin.db.query",
        wireParams,
        GATEWAY_SERVICE_IPC_CALLER,
        this.ipcOpts(opts),
      )) as Partial<PluginQueryResult>;
      return {
        columns: Array.isArray(raw?.columns) ? raw.columns.map(String) : [],
        rows: decodeSqlRows(raw?.rows),
        truncated: raw?.truncated === true,
      };
    } catch (err) {
      throw mapDaemonError(err);
    }
  }

  /** Execute a read-only query and map rows to column-keyed plain objects. */
  async queryObjects<T extends object = Record<string, unknown>>(
    sql: string,
    params?: readonly PluginSqlParam[],
    opts?: DaemonIpcCallOptions & { maxRows?: number },
  ): Promise<{ rows: T[]; truncated: boolean }> {
    const res = await this.query(sql, params, opts);
    const rows = res.rows.map((row) => {
      const obj: Record<string, unknown> = {};
      for (let i = 0; i < res.columns.length; i += 1) {
        const col = res.columns[i]!;
        obj[col] = row[i];
      }
      return obj as unknown as T;
    });
    return { rows, truncated: res.truncated };
  }

  /** Execute a single write statement via `plugin.db.execute`. */
  async execute(
    sql: string,
    params?: readonly PluginSqlParam[],
    opts?: DaemonIpcCallOptions,
  ): Promise<PluginBatchResult> {
    const checkedSql = assertPortablePluginSql(sql);
    try {
      const raw = (await callDaemonQuery(
        "plugin.db.execute",
        {
          pluginToken: this.pluginToken,
          sql: checkedSql,
          params: encodeSqlParams(params),
        },
        GATEWAY_SERVICE_IPC_CALLER,
        this.ipcOpts(opts),
      )) as Partial<PluginBatchResult>;
      return {
        totalChanges: Number(raw?.totalChanges ?? 0),
        statementChanges: Array.isArray(raw?.statementChanges)
          ? raw.statementChanges.map(Number)
          : [],
        elapsedMs: Number(raw?.elapsedMs ?? 0),
      };
    } catch (err) {
      throw mapDaemonError(err);
    }
  }

  /** Execute an atomic write or schema-migration batch via `plugin.db.batch`. */
  async batch(
    statements: readonly PluginSqlStatement[],
    mode: PluginBatchMode = "normal",
    opts?: DaemonIpcCallOptions,
  ): Promise<PluginBatchResult> {
    if (!Array.isArray(statements) || statements.length === 0) {
      throw new GatewayPluginDbError("invalid", "plugin.db.batch requires at least one statement");
    }
    const wireStatements = statements.map((stmt) => ({
      sql: assertPortablePluginSql(stmt.sql),
      params: encodeSqlParams(stmt.params),
    }));
    try {
      const raw = (await callDaemonQuery(
        "plugin.db.batch",
        {
          pluginToken: this.pluginToken,
          statements: wireStatements,
          mode,
        },
        GATEWAY_SERVICE_IPC_CALLER,
        this.ipcOpts(opts),
      )) as Partial<PluginBatchResult>;
      return {
        totalChanges: Number(raw?.totalChanges ?? 0),
        statementChanges: Array.isArray(raw?.statementChanges)
          ? raw.statementChanges.map(Number)
          : [],
        elapsedMs: Number(raw?.elapsedMs ?? 0),
      };
    } catch (err) {
      throw mapDaemonError(err);
    }
  }

  /** List tables and shared views visible to the Gateway credential via `plugin.db.tables`. */
  async listTables(opts?: DaemonIpcCallOptions): Promise<PluginTableInfo[]> {
    try {
      const raw = (await callDaemonQuery(
        "plugin.db.tables",
        { pluginToken: this.pluginToken },
        GATEWAY_SERVICE_IPC_CALLER,
        this.ipcOpts(opts),
      )) as { tables?: PluginTableInfo[] };
      return Array.isArray(raw?.tables) ? raw.tables : [];
    } catch (err) {
      throw mapDaemonError(err);
    }
  }

  /**
   * Read rows from a declared read-only shared view (`core_shared_*_v1`, `identities_*_v1`,
   * `accounts_*_v1`, `proxy_*_v1`) with strict view-name validation and bounded row cap.
   */
  async readSharedView<T extends object = Record<string, unknown>>(
    view: GatewayConsumedSharedView,
    opts?: DaemonIpcCallOptions & { limit?: number },
  ): Promise<{ rows: T[]; truncated: boolean }> {
    const safeView = assertGatewaySharedView(view);
    const limit = Math.max(1, Math.min(opts?.limit ?? DEFAULT_MAX_QUERY_ROWS, 10_000));
    return this.queryObjects<T>(`SELECT * FROM ${safeView} LIMIT ?`, [limit], {
      ...opts,
      maxRows: limit,
    });
  }
}

/** Return true iff `NEXUS_PLUGIN_DB_TOKEN` is configured with a valid `nx_plg_*` credential. */
export function hasGatewayPluginDbToken(env: NodeJS.ProcessEnv = process.env): boolean {
  const raw = (env.NEXUS_PLUGIN_DB_TOKEN ?? "").trim();
  return raw.startsWith(PLUGIN_CREDENTIAL_PREFIX) && raw.length > PLUGIN_CREDENTIAL_PREFIX.length;
}
