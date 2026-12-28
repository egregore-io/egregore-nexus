/**
 * T-1868 Slice 2a: Daemon plugin-db IPC client & repository seam for Gateway durable storage.
 *
 * Routes Gateway durable `gateway_*` reads/writes and shared-view queries strictly through the
 * Nexus daemon's `plugin.db.{query,execute,batch,tables}` IPC over `daemon-ipc-endpoint.json`,
 * obeying the daemon's SQLite authorizer and writer queue with zero direct `nexus.db` file opens.
 */

import { existsSync, watch, type FSWatcher } from "node:fs";
import { homedir } from "node:os";
import { dirname, join, resolve } from "node:path";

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
  /** Optional dynamic token provider for daemon-restart token refresh (`plugin.db.capability_token`). */
  tokenProvider?: () => Promise<string>;
  /** Optional explicit `$NEXUS_HOME` override (defaults to `process.env.NEXUS_HOME` or `~/.nexus`). */
  nexusHome?: string;
  /** Default IPC timeout in milliseconds (defaults to 10_000). */
  timeoutMs?: number;
}

export interface GatewayCapabilityTokenResponse {
  pluginId: string;
  pluginToken: string;
  migrationCompleted: boolean;
  identitiesPluginActive?: boolean;
}

export interface GatewayPluginDbProbeResult {
  status: "ready" | "migrating" | "failed";
  pluginId: string;
  pluginToken?: string;
  migrationCompleted: boolean;
  reason?: string;
}

export interface PluginTableDigestResult {
  rowCount: number;
  digest: string;
}

function isTransientDaemonBootError(err: unknown): boolean {
  if (err instanceof DaemonIpcError) {
    if (err.code === -32001 || err.code === -32002 || err.code === -32602) {
      return false;
    }
    return /not ready|starting|migrating|not registered|unavailable|temporarily/i.test(err.message);
  }
  const code = (err as { code?: unknown })?.code;
  if (
    code === "ENOENT" ||
    code === "ECONNREFUSED" ||
    code === "ECONNRESET" ||
    code === "EPIPE"
  ) {
    return true;
  }
  const msg = err instanceof Error ? err.message : String(err ?? "");
  return /ENOENT|ECONNREFUSED|ECONNRESET|EPIPE|daemon-ipc-endpoint\.json|socket.*not found/i.test(msg);
}

/**
 * Event-driven wait for `daemon-ipc-endpoint.json` / `daemon-ipc.sock` changes under `nexusHome`
 * using `fs.watch`, with a bounded fallback timer so socket-bind races or platforms that coalesce
 * watcher events still make forward progress without tight polling.
 */
export function waitForDaemonIpcBootEvent(
  nexusHome: string,
  fallbackMs: number,
  signal?: AbortSignal,
): Promise<void> {
  if (signal?.aborted) return Promise.resolve();
  const boundedFallbackMs = Math.max(10, Math.floor(fallbackMs));
  return new Promise<void>((resolveWait) => {
    let settled = false;
    let watcher: FSWatcher | undefined;
    let timer: ReturnType<typeof setTimeout> | undefined;

    const finish = () => {
      if (settled) return;
      settled = true;
      if (timer !== undefined) clearTimeout(timer);
      if (watcher) {
        try {
          watcher.close();
        } catch {
          // Best-effort close.
        }
      }
      signal?.removeEventListener("abort", finish);
      resolveWait();
    };

    if (signal) {
      signal.addEventListener("abort", finish, { once: true });
    }

    const watchDir = existsSync(nexusHome) ? nexusHome : dirname(resolve(nexusHome));
    try {
      watcher = watch(watchDir, { persistent: false }, (_eventType, filename) => {
        if (
          !filename ||
          filename === "daemon-ipc-endpoint.json" ||
          filename === "daemon-ipc.sock" ||
          filename === "daemon.lock" ||
          filename === resolve(nexusHome).split(/[\\/]/).pop()
        ) {
          finish();
        }
      });
      watcher.on("error", () => {
        if (watcher) {
          try {
            watcher.close();
          } catch {
            // Ignore close failure.
          }
          watcher = undefined;
        }
      });
    } catch {
      watcher = undefined;
    }

    timer = setTimeout(finish, boundedFallbackMs);
    if (typeof timer === "object" && timer !== null && "unref" in timer) {
      (timer as { unref?: () => void }).unref?.();
    }
  });
}

/**
 * Acquire the daemon's live boot-scoped `nx_plg_*` DB token for the active `gateway.remote`
 * plugin over local daemon IPC (`plugin.db.capability_token`). Strictly authorized on the daemon
 * side by OS-verified local operator / `nexus-gateway.service` provenance.
 *
 * Includes event-driven startup wait (`fs.watch` on `nexusHome`) when `nexus-daemon` is
 * concurrently binding `daemon-ipc-endpoint.json`, with a bounded fallback timer.
 */
export async function fetchGatewayPluginDbToken(
  opts?: DaemonIpcCallOptions & { waitForDaemonMs?: number },
): Promise<GatewayCapabilityTokenResponse> {
  const waitBudgetMs = opts?.waitForDaemonMs ?? 30_000;
  const resolvedNexusHome =
    opts?.nexusHome?.trim() || process.env.NEXUS_HOME?.trim() || join(homedir(), ".nexus");
  const deadline = Date.now() + waitBudgetMs;
  let attempt = 0;
  while (true) {
    try {
      const raw = (await callDaemonQuery(
        "plugin.db.capability_token",
        { capability: "gateway.remote" },
        GATEWAY_SERVICE_IPC_CALLER,
        {
          nexusHome: opts?.nexusHome,
          timeoutMs: opts?.timeoutMs ?? 35_000,
          requestId: opts?.requestId,
          signal: opts?.signal,
        },
      )) as Partial<GatewayCapabilityTokenResponse>;
      const token = resolvePluginToken(typeof raw?.pluginToken === "string" ? raw.pluginToken : "");
      return {
        pluginId: typeof raw?.pluginId === "string" && raw.pluginId ? raw.pluginId : "gateway",
        pluginToken: token,
        migrationCompleted: raw?.migrationCompleted === true,
        ...(typeof raw?.identitiesPluginActive === "boolean"
          ? { identitiesPluginActive: raw.identitiesPluginActive }
          : {}),
      };
    } catch (err) {
      const remainingMs = deadline - Date.now();
      if (
        isTransientDaemonBootError(err) &&
        !opts?.signal?.aborted &&
        remainingMs > 0
      ) {
        const fallbackMs = Math.min(remainingMs, Math.min(1_000, 100 * Math.pow(2, attempt)));
        attempt += 1;
        await waitForDaemonIpcBootEvent(resolvedNexusHome, fallbackMs, opts?.signal);
        continue;
      }
      throw mapDaemonError(err);
    }
  }
}

/**
 * Non-blocking probe of Gateway's daemon-managed `plugin.db` migration readiness.
 * Never throws on in-progress or failed migration: returns structured `{ status: "ready" | "migrating" | "failed" }`.
 */
export async function probeGatewayPluginDbReady(
  opts?: DaemonIpcCallOptions & { waitMs?: number },
): Promise<GatewayPluginDbProbeResult> {
  const waitMs = Math.max(0, Math.min(opts?.waitMs ?? 500, 30_000));
  try {
    const raw = (await callDaemonQuery(
      "plugin.db.capability_token",
      { capability: "gateway.remote", probe: true, waitMs },
      GATEWAY_SERVICE_IPC_CALLER,
      {
        nexusHome: opts?.nexusHome,
        timeoutMs: Math.max(waitMs + 5_000, opts?.timeoutMs ?? 10_000),
        requestId: opts?.requestId,
        signal: opts?.signal,
      },
    )) as Partial<GatewayPluginDbProbeResult>;
    const pluginId = typeof raw?.pluginId === "string" && raw.pluginId ? raw.pluginId : "gateway";
    const status = raw?.status;
    if (
      status === "ready" &&
      raw?.migrationCompleted === true &&
      typeof raw?.pluginToken === "string" &&
      raw.pluginToken.startsWith(PLUGIN_CREDENTIAL_PREFIX)
    ) {
      return {
        status: "ready",
        pluginId,
        pluginToken: raw.pluginToken,
        migrationCompleted: true,
      };
    }
    if (status === "failed") {
      return {
        status: "failed",
        pluginId,
        migrationCompleted: false,
        reason: typeof raw?.reason === "string" ? raw.reason : "gateway migration failed",
      };
    }
    return {
      status: "migrating",
      pluginId,
      migrationCompleted: false,
      reason: typeof raw?.reason === "string" ? raw.reason : "gateway migration in progress",
    };
  } catch (err) {
    if (isTransientDaemonBootError(err)) {
      return {
        status: "migrating",
        pluginId: "gateway",
        migrationCompleted: false,
        reason: "waiting for daemon IPC endpoint",
      };
    }
    const msg = err instanceof Error ? err.message : String(err ?? "gateway migration check failed");
    return {
      status: "failed",
      pluginId: "gateway",
      migrationCompleted: false,
      reason: msg,
    };
  }
}

/**
 * Ask the daemon to automatically resume/retry Gateway's idempotent `on-enable` migration hook.
 * Strictly permitted for local operator or `GATEWAY_SERVICE_IPC_CALLER` on `pluginId === "gateway"`.
 */
export async function retryGatewayPluginMigration(
  opts?: DaemonIpcCallOptions,
): Promise<{ ok: boolean; error?: string }> {
  try {
    await callDaemonQuery(
      "plugin.retry",
      { pluginId: "gateway", yes: true },
      GATEWAY_SERVICE_IPC_CALLER,
      {
        nexusHome: opts?.nexusHome,
        timeoutMs: opts?.timeoutMs ?? 300_000,
        requestId: opts?.requestId,
        signal: opts?.signal,
      },
    );
    return { ok: true };
  } catch (err) {
    return {
      ok: false,
      error: err instanceof Error ? err.message : String(err ?? "gateway migration retry failed"),
    };
  }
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
  private pluginToken: string;
  private readonly tokenProvider?: () => Promise<string>;
  private pendingTokenRefresh?: Promise<string>;
  private readonly nexusHome?: string;
  private readonly timeoutMs: number;

  constructor(opts: GatewayPluginDbClientOptions = {}) {
    this.pluginToken = resolvePluginToken(opts.pluginToken);
    this.tokenProvider = opts.tokenProvider;
    this.nexusHome = opts.nexusHome;
    this.timeoutMs = opts.timeoutMs ?? DEFAULT_PLUGIN_DB_TIMEOUT_MS;
  }

  /** Explicitly configured `NEXUS_HOME` directory (undefined for in-memory test mocks). */
  get configuredNexusHome(): string | undefined {
    return this.nexusHome;
  }

  /** Current boot-scoped `nx_plg_*` bearer token held by this client. */
  get currentPluginToken(): string {
    return this.pluginToken;
  }

  private async refreshPluginTokenIfSupported(staleToken: string): Promise<string | null> {
    if (!this.tokenProvider) return null;
    if (this.pluginToken !== staleToken) {
      return this.pluginToken;
    }
    if (!this.pendingTokenRefresh) {
      const provider = this.tokenProvider;
      this.pendingTokenRefresh = (async () => {
        const next = resolvePluginToken(await provider());
        this.pluginToken = next;
        return next;
      })().finally(() => {
        this.pendingTokenRefresh = undefined;
      });
    }
    return this.pendingTokenRefresh;
  }

  private async runWithTokenRefresh<T>(run: (token: string) => Promise<T>): Promise<T> {
    const token = this.pluginToken;
    try {
      return await run(token);
    } catch (err) {
      const mapped = mapDaemonError(err);
      if (mapped.kind === "unauthorized" && this.tokenProvider) {
        try {
          const refreshed = await this.refreshPluginTokenIfSupported(token);
          if (refreshed && refreshed !== token) {
            return await run(refreshed);
          }
        } catch (refreshErr) {
          throw mapDaemonError(refreshErr);
        }
      }
      throw mapped;
    }
  }

  private ipcOpts(opts?: DaemonIpcCallOptions): DaemonIpcCallOptions {
    return {
      nexusHome: opts?.nexusHome ?? this.nexusHome,
      timeoutMs: opts?.timeoutMs ?? this.timeoutMs,
      requestId: opts?.requestId,
      signal: opts?.signal,
    };
  }

  /** Execute one read-only SQL query via `plugin.db.query` with bounded jittered retry on backpressure. */
  async query(
    sql: string,
    params?: readonly PluginSqlParam[],
    opts?: DaemonIpcCallOptions & { maxRows?: number; noRetry?: boolean },
  ): Promise<PluginQueryResult> {
    const checkedSql = assertPortablePluginSql(sql);
    const encodedParams = encodeSqlParams(params);
    const isReadinessProbe =
      encodedParams.length === 0
      && checkedSql.trim().replace(/;+$/, "").trim().toUpperCase() === "SELECT 1";
    const maxAttempts = opts?.noRetry || isReadinessProbe ? 1 : 3;
    for (let attempt = 0; attempt < maxAttempts; attempt += 1) {
      try {
        return await this.runWithTokenRefresh(async (token) => {
          const wireParams: Record<string, unknown> = {
            pluginToken: token,
            sql: checkedSql,
            params: encodedParams,
          };
          if (opts?.maxRows !== undefined) {
            wireParams.maxRows = opts.maxRows;
          }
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
        });
      } catch (err) {
        const mapped = mapDaemonError(err);
        // Never retry on timeout: the query already spent its deadline, and retrying multiplies
        // queue pressure under slow disk or antivirus scans.
        const retryable =
          mapped.kind === "rate_limited"
          || mapped.kind === "transport";
        if (!retryable || attempt + 1 >= maxAttempts || opts?.signal?.aborted) {
          throw mapped;
        }
        const baseMs = Math.min(75 * Math.pow(2, attempt), 500);
        const delayMs = Math.max(40, Math.round(baseMs * (0.5 + Math.random())));
        await sleepWithAbort(delayMs, opts?.signal);
      }
    }
    throw new GatewayPluginDbError("store", "plugin.db.query retry loop exhausted");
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
    const encodedParams = encodeSqlParams(params);
    return this.runWithTokenRefresh(async (token) => {
      const raw = (await callDaemonQuery(
        "plugin.db.execute",
        {
          pluginToken: token,
          sql: checkedSql,
          params: encodedParams,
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
    });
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
    return this.runWithTokenRefresh(async (token) => {
      const raw = (await callDaemonQuery(
        "plugin.db.batch",
        {
          pluginToken: token,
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
    });
  }

  /** List tables and shared views visible to the Gateway credential via `plugin.db.tables`. */
  async listTables(opts?: DaemonIpcCallOptions): Promise<PluginTableInfo[]> {
    return this.runWithTokenRefresh(async (token) => {
      const raw = (await callDaemonQuery(
        "plugin.db.tables",
        { pluginToken: token },
        GATEWAY_SERVICE_IPC_CALLER,
        this.ipcOpts(opts),
      )) as { tables?: PluginTableInfo[] };
      return Array.isArray(raw?.tables) ? raw.tables : [];
    });
  }

  /**
   * Read-only deterministic `(rowCount, digest)` summary for one Gateway-owned `gateway_*` table
   * inside `nexus.db`, computed directly in Core SQLite without serializing rows over IPC.
   */
  async tableDigest(
    table: string,
    columns: readonly string[],
    opts?: DaemonIpcCallOptions,
  ): Promise<PluginTableDigestResult> {
    if (!table.startsWith("gateway_")) {
      throw new GatewayPluginDbError(
        "invalid",
        `tableDigest requires a gateway_* table, got '${table}'`,
      );
    }
    const raw = (await this.runWithTokenRefresh((token) =>
      callDaemonQuery(
        "plugin.db.table_digest",
        { pluginToken: token, table, columns: [...columns] },
        GATEWAY_SERVICE_IPC_CALLER,
        this.ipcOpts(opts),
      ),
    )) as Partial<PluginTableDigestResult>;
    return {
      rowCount: Number(raw?.rowCount ?? 0),
      digest: typeof raw?.digest === "string" ? raw.digest : "",
    };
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

function sleepWithAbort(delayMs: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) {
    return Promise.reject(
      new GatewayPluginDbError("timeout", "plugin.db.query retry aborted"),
    );
  }
  return new Promise((resolve, reject) => {
    const onAbort = () => {
      clearTimeout(timer);
      reject(new GatewayPluginDbError("timeout", "plugin.db.query retry aborted"));
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, delayMs);
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}
