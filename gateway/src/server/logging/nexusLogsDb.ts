import { AsyncLocalStorage } from "node:async_hooks";
import { randomBytes } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";

import { resolveNexusHome } from "../peer/nodeIdentity";

export const LOG_SCHEMA_VERSION = 1 as const;
export const MAX_STDERR_TAIL_BYTES = 4096;
export const NEXUS_TRACE_HEADER = "x-nexus-trace-id";

export type LogLevel = "debug" | "info" | "warn" | "error";
export type LogOutcome = "ok" | "fail" | "retry" | "skip" | "held" | "timeout" | "cancelled";

export interface LogErrorDetail {
  kind: string;
  code?: string;
  message: string;
  exit_code?: number | null;
  signal?: string | null;
  http_status?: number;
  stderr_tail?: string;
  cause?: string;
}

export interface StructuredLogRecord {
  id?: number;
  v: 1;
  ts_ms: number;
  ts: string;
  level: LogLevel;
  component: string;
  event: string;
  summary: string;
  outcome?: LogOutcome;
  trace_id?: string;
  node: string;
  agent?: string;
  session_id?: string;
  client_message_id?: string;
  duration_ms?: number;
  error?: LogErrorDetail;
  data?: Record<string, unknown>;
}

export interface EmitLogInput {
  level: LogLevel;
  component?: string;
  event: string;
  summary: string;
  outcome?: LogOutcome;
  trace_id?: string;
  agent?: string;
  session_id?: string;
  client_message_id?: string;
  duration_ms?: number;
  error?: LogErrorDetail;
  data?: Record<string, unknown>;
}

export interface LogQueryFilter {
  agent?: string;
  events?: string[];
  minLevel?: LogLevel;
  sinceMs?: number;
  untilMs?: number;
  traceId?: string;
  clientMessageId?: string;
  components?: string[];
  outcome?: LogOutcome;
  search?: string;
  afterId?: number;
  limit?: number;
  ascending?: boolean;
}

export interface EventCatalogEntry {
  event: string;
  default_level: LogLevel;
  component: string;
  description: string;
}

export const EVENT_CATALOG: readonly EventCatalogEntry[] = [
  { event: "daemon.boot.start", default_level: "info", component: "daemon", description: "Nexus daemon startup initiated." },
  { event: "daemon.boot.ready", default_level: "info", component: "daemon", description: "Nexus daemon ready and accepting IPC." },
  { event: "daemon.binary.snapshot", default_level: "info", component: "daemon", description: "Recorded resolved nexus binary path, symlink target, mtime, and SHA-256." },
  { event: "daemon.binary.changed", default_level: "warn", component: "daemon", description: "Resolved nexus binary changed since previous snapshot." },
  { event: "agent.launch.start", default_level: "info", component: "daemon", description: "Agent spawn/launch requested." },
  { event: "agent.launch.binary_snapshot", default_level: "info", component: "daemon", description: "Resolved harness binary path, symlink target, mtime, and SHA-256." },
  { event: "agent.launch.binary_changed", default_level: "warn", component: "daemon", description: "Harness binary changed on disk since previous snapshot." },
  { event: "agent.launch.account_selected", default_level: "info", component: "daemon", description: "Account chosen for agent launch (label and env key names only)." },
  { event: "agent.launch.ok", default_level: "info", component: "daemon", description: "Agent launched and registered." },
  { event: "agent.launch.fail", default_level: "error", component: "daemon", description: "Agent launch failed with structured cause." },
  { event: "agent.exit", default_level: "warn", component: "daemon", description: "Agent child process exited with exit code, signal, and scrubbed stderr tail." },
  { event: "session.offline", default_level: "warn", component: "daemon", description: "Session marked offline with explicit reason." },
  { event: "session.dead_probe", default_level: "warn", component: "daemon", description: "Dead harness/PTY liveness probe detected." },
  { event: "delivery.queue.held", default_level: "warn", component: "daemon", description: "Delivery held for non-idle/paused/rate-limited session." },
  { event: "delivery.queue.deferred", default_level: "warn", component: "daemon", description: "Repeated pre-entry delivery deferral on head-of-line obligation." },
  { event: "delivery.proxy.input_seen", default_level: "info", component: "proxy", description: "Proxy observed model input for an active session." },
  { event: "delivery.proxy.error", default_level: "warn", component: "proxy", description: "Proxy reported upstream or routing error." },
  { event: "delivery.proxy.ipc_error", default_level: "warn", component: "proxy", description: "Proxy failed to deliver event to daemon IPC." },
  { event: "proxy.usage.observed", default_level: "info", component: "proxy", description: "Proxy observed body-free token usage for a model response." },
  { event: "proxy.quota.observed", default_level: "info", component: "proxy", description: "Proxy observed passive upstream rate-limit or quota windows." },
  { event: "proxy.route.fallback_direct", default_level: "warn", component: "daemon", description: "Agent launch fell back to direct upstream because the local proxy was unavailable." },
  { event: "recording.child.start", default_level: "info", component: "gateway", description: "Recording hook child process started." },
  { event: "recording.child.exit", default_level: "error", component: "gateway", description: "Recording hook child exited with exit code, signal, and scrubbed stderr tail." },
  { event: "recording.worker.exit", default_level: "error", component: "gateway", description: "Recorder worker process exited with exit code, signal, and scrubbed stderr tail." },
  { event: "recording.fence.exit", default_level: "error", component: "gateway", description: "Recording root kernel fence exited unexpectedly." },
  { event: "recording.write.fail", default_level: "error", component: "gateway", description: "Recording hook admission or write failed." },
  { event: "plugin.add", default_level: "info", component: "cli", description: "Plugin installed." },
  { event: "plugin.enable", default_level: "info", component: "cli", description: "Plugin enabled." },
  { event: "plugin.disable", default_level: "info", component: "cli", description: "Plugin disabled." },
  { event: "plugin.remove", default_level: "info", component: "cli", description: "Plugin removed." },
  { event: "plugin.http.request", default_level: "info", component: "gateway", description: "Gateway dispatched plugin subprocess call." },
  { event: "plugin.http.error", default_level: "warn", component: "gateway", description: "Gateway plugin subprocess failed." },
  { event: "gateway.http.error", default_level: "warn", component: "gateway", description: "Gateway HTTP API returned 5xx or unexpected error." },
  { event: "gateway.relay.error", default_level: "warn", component: "gateway", description: "Gateway push relay consumer or framing error." },
  { event: "install.step.start", default_level: "info", component: "installer", description: "Install or update step started." },
  { event: "install.step.ok", default_level: "info", component: "installer", description: "Install or update step completed." },
  { event: "install.step.fail", default_level: "error", component: "installer", description: "Install or update step failed." },
  { event: "lens.bridge.invoke_slow", default_level: "warn", component: "lens", description: "Lens Python bridge command exceeded slow threshold." },
  { event: "lens.bridge.invoke_timeout", default_level: "error", component: "lens", description: "Lens Python bridge command timed out." },
  { event: "lens.bridge.queue_full", default_level: "error", component: "lens", description: "Lens invoke queue saturated." },
  { event: "lens.delivery.transition", default_level: "info", component: "lens", description: "Lens outgoing message delivery state transition." },
  { event: "log.dropped", default_level: "warn", component: "daemon", description: "Low-priority log events dropped under writer backpressure." },
  { event: "log.archive.complete", default_level: "info", component: "daemon", description: "30-day log archive compaction completed." },
];

const LEVEL_RANK: Record<LogLevel, number> = {
  debug: 10,
  info: 20,
  warn: 30,
  error: 40,
};

export function parseLogLevel(raw?: string | null): LogLevel | undefined {
  if (!raw) return undefined;
  switch (raw.trim().toLowerCase()) {
    case "trace":
    case "debug": return "debug";
    case "info": return "info";
    case "warn":
    case "warning": return "warn";
    case "error":
    case "err":
    case "fatal": return "error";
    default: return undefined;
  }
}

export function parseLogOutcome(raw?: string | null): LogOutcome | undefined {
  if (!raw) return undefined;
  switch (raw.trim().toLowerCase()) {
    case "ok": return "ok";
    case "fail":
    case "failed":
    case "error": return "fail";
    case "retry":
    case "retried": return "retry";
    case "skip":
    case "skipped": return "skip";
    case "held":
    case "queued": return "held";
    case "timeout":
    case "timed_out": return "timeout";
    case "cancelled":
    case "canceled": return "cancelled";
    default: return undefined;
  }
}

const traceStorage = new AsyncLocalStorage<{ traceId: string }>();

export function mintTraceId(): string {
  return `tr_${randomBytes(9).toString("hex")}`;
}

export function sanitizeTraceId(raw: string | null | undefined): string | undefined {
  if (!raw) return undefined;
  const trimmed = raw.trim();
  if (!trimmed || trimmed.length > 96) return undefined;
  if (!/^[A-Za-z0-9._:-]+$/.test(trimmed)) return undefined;
  return trimmed;
}

export function currentTraceId(): string | undefined {
  return traceStorage.getStore()?.traceId;
}

export function withTraceContext<T>(traceId: string, fn: () => T): T {
  return traceStorage.run({ traceId }, fn);
}

export function extractOrMintTraceId(headers: Headers | Record<string, string | string[] | undefined>): string {
  let raw: string | null | undefined;
  if (headers instanceof Headers) {
    raw = headers.get(NEXUS_TRACE_HEADER) ?? headers.get("x-request-id");
  } else {
    const val = headers[NEXUS_TRACE_HEADER] ?? headers["X-Nexus-Trace-Id"] ?? headers["x-request-id"];
    raw = Array.isArray(val) ? val[0] : val;
  }
  return sanitizeTraceId(raw) ?? mintTraceId();
}

const SECRET_PATTERNS: readonly RegExp[] = [
  /\bBearer\s+[A-Za-z0-9._~+/=-]{8,}/gi,
  /\bBasic\s+[A-Za-z0-9+/=]{8,}/gi,
  /\b(authorization|cookie|set-cookie|x-nexus-csrf|x-nexus-client-key|x-nexus-local-ipc-token|api[-_]?key|access[-_]?token|refresh[-_]?token|client[-_]?secret)\s*[:=]\s*[^\s,;'"}\]]+/gi,
  /\b(NEXUS_CLIENT_KEY|NEXUS_MCP_TOKEN|NEXUS_OPERATOR_SECRET|ANTHROPIC_API_KEY|OPENAI_API_KEY|GEMINI_API_KEY|GOOGLE_API_KEY)\s*=\s*[^\s,;'"}\]]+/g,
  /\b(?:sk-[A-Za-z0-9_-]{12,}|gh[pousr]_[A-Za-z0-9]{16,}|xox[baprs]-[A-Za-z0-9-]{10,}|AIza[0-9A-Za-z_-]{20,})\b/g,
];

const SENSITIVE_KEY_RE = /(?:token|secret|password|passwd|authorization|cookie|csrf|client_key|api_key|private_key|credential|prompt_body|message_body)/i;

export function scrubSecrets(input: string): string {
  let out = input;
  for (const re of SECRET_PATTERNS) {
    out = out.replace(re, (match, key) => (typeof key === "string" ? `${key}=[REDACTED]` : "[REDACTED]"));
  }
  return out;
}

export function scrubObject(value: unknown, depth = 0): unknown {
  if (depth > 8 || value === null || value === undefined) return value;
  if (typeof value === "string") return scrubSecrets(value);
  if (Array.isArray(value)) return value.slice(0, 64).map((v) => scrubObject(v, depth + 1));
  if (typeof value === "object") {
    const out: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(value as Record<string, unknown>)) {
      if (SENSITIVE_KEY_RE.test(k)) {
        out[k] = "[REDACTED]";
      } else {
        out[k] = scrubObject(v, depth + 1);
      }
    }
    return out;
  }
  return value;
}

export function truncateStderrTail(raw: string, maxBytes = MAX_STDERR_TAIL_BYTES): string | undefined {
  const scrubbed = scrubSecrets(raw).trim();
  if (!scrubbed) return undefined;
  const buf = Buffer.from(scrubbed, "utf8");
  if (buf.length <= maxBytes) return scrubbed;
  return buf.subarray(buf.length - maxBytes).toString("utf8");
}

export function eventMatchesGlob(event: string, pattern: string): boolean {
  const pat = pattern.trim();
  if (!pat || pat === "*") return true;
  if (!pat.includes("*")) return event === pat;
  const escaped = pat.replace(/[.+?^${}()|[\]\\]/g, "\\$&").replace(/\*/g, ".*");
  return new RegExp(`^${escaped}$`).test(event);
}

export function parseTimeSpec(raw: string | null | undefined, nowMs = Date.now()): number | undefined {
  if (!raw) return undefined;
  const s = raw.trim();
  if (!s) return undefined;
  const rel = /^(\d+)\s*(ms|s|m|h|d|w)$/i.exec(s);
  if (rel) {
    const amount = Number(rel[1]);
    const unit = rel[2]!.toLowerCase();
    const mult =
      unit === "ms" ? 1 :
      unit === "s" ? 1_000 :
      unit === "m" ? 60_000 :
      unit === "h" ? 3_600_000 :
      unit === "d" ? 86_400_000 :
      7 * 86_400_000;
    return nowMs - amount * mult;
  }
  if (/^\d{10,16}$/.test(s)) {
    const n = Number(s);
    return n < 10_000_000_000 ? n * 1000 : n;
  }
  const parsed = Date.parse(s);
  return Number.isFinite(parsed) ? parsed : undefined;
}

export function nexusLogsDbPath(nexusHome = resolveNexusHome()): string {
  return path.join(nexusHome, "logs", "logs.db");
}

const LOGS_SCHEMA_SQL = `
CREATE TABLE IF NOT EXISTS log_events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  v INTEGER NOT NULL DEFAULT 1,
  ts_ms INTEGER NOT NULL,
  ts TEXT NOT NULL,
  level TEXT NOT NULL,
  level_rank INTEGER NOT NULL DEFAULT 20,
  component TEXT NOT NULL,
  event TEXT NOT NULL,
  summary TEXT NOT NULL,
  outcome TEXT,
  trace_id TEXT,
  node TEXT NOT NULL,
  agent TEXT,
  session_id TEXT,
  client_message_id TEXT,
  duration_ms INTEGER,
  error_json TEXT,
  data_json TEXT
);
CREATE INDEX IF NOT EXISTS idx_log_events_ts ON log_events (ts_ms DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_log_events_trace ON log_events (trace_id, ts_ms);
CREATE INDEX IF NOT EXISTS idx_log_events_agent ON log_events (agent, ts_ms DESC);
CREATE INDEX IF NOT EXISTS idx_log_events_event ON log_events (event, ts_ms DESC);
CREATE INDEX IF NOT EXISTS idx_log_events_level ON log_events (level_rank, ts_ms DESC);
CREATE INDEX IF NOT EXISTS idx_log_events_component ON log_events (component, ts_ms DESC);
CREATE INDEX IF NOT EXISTS idx_log_events_client_msg ON log_events (client_message_id, ts_ms);
`;

const dbCache = new Map<string, DatabaseSync>();
type LogListener = (record: StructuredLogRecord) => void;
const logListeners = new Set<LogListener>();

export function subscribeGatewayLogs(listener: LogListener): () => void {
  logListeners.add(listener);
  return () => {
    logListeners.delete(listener);
  };
}

export function openNexusLogsDb(dbPath = nexusLogsDbPath()): DatabaseSync {
  const existing = dbCache.get(dbPath);
  if (existing) return existing;
  const dir = path.dirname(dbPath);
  fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
  const db = new DatabaseSync(dbPath);
  db.exec("PRAGMA auto_vacuum = INCREMENTAL");
  db.exec("PRAGMA journal_mode = WAL");
  db.exec("PRAGMA synchronous = NORMAL");
  db.exec("PRAGMA busy_timeout = 5000");
  db.exec("PRAGMA temp_store = MEMORY");
  db.exec(LOGS_SCHEMA_SQL);
  try {
    fs.chmodSync(dbPath, 0o600);
  } catch {
    // Best-effort permission hardening on POSIX.
  }
  dbCache.set(dbPath, db);
  return db;
}

export function closeNexusLogsDbForTest(dbPath?: string): void {
  if (dbPath) {
    const db = dbCache.get(dbPath);
    if (db) {
      db.close();
      dbCache.delete(dbPath);
    }
    return;
  }
  for (const [k, db] of dbCache.entries()) {
    try { db.close(); } catch { /* ignore */ }
    dbCache.delete(k);
  }
}

function appendGatewaySpool(record: StructuredLogRecord, nexusHome = resolveNexusHome()): void {
  try {
    const dir = path.join(nexusHome, "logs");
    fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
    fs.appendFileSync(path.join(dir, "spool-gateway.jsonl"), `${JSON.stringify(record)}\n`, {
      mode: 0o600,
    });
  } catch (error) {
    process.stderr.write(
      `[gateway:logs] failed to write logs.db and emergency spool: ${error instanceof Error ? error.message : String(error)}\n`,
    );
  }
}

function insertRecordIntoDb(db: DatabaseSync, record: StructuredLogRecord): number {
  const stmt = db.prepare(`
    INSERT INTO log_events (
      v, ts_ms, ts, level, level_rank, component, event, summary,
      outcome, trace_id, node, agent, session_id, client_message_id,
      duration_ms, error_json, data_json
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
  `);
  const res = stmt.run(
    record.v,
    record.ts_ms,
    record.ts,
    record.level,
    LEVEL_RANK[record.level] ?? 20,
    record.component,
    record.event,
    record.summary,
    record.outcome ?? null,
    record.trace_id ?? null,
    record.node,
    record.agent ?? null,
    record.session_id ?? null,
    record.client_message_id ?? null,
    record.duration_ms ?? null,
    record.error ? JSON.stringify(record.error) : null,
    record.data && Object.keys(record.data).length > 0 ? JSON.stringify(record.data) : null,
  );
  return Number(res.lastInsertRowid ?? 0);
}

export function emitGatewayLog(
  input: EmitLogInput,
  options?: { dbPath?: string; nexusHome?: string },
): StructuredLogRecord {
  const tsMs = Date.now();
  const scrubbedError: LogErrorDetail | undefined = input.error
    ? {
        ...input.error,
        message: scrubSecrets(input.error.message),
        stderr_tail: input.error.stderr_tail
          ? truncateStderrTail(input.error.stderr_tail)
          : undefined,
        cause: input.error.cause ? scrubSecrets(input.error.cause) : undefined,
      }
    : undefined;
  const record: StructuredLogRecord = {
    v: LOG_SCHEMA_VERSION,
    ts_ms: tsMs,
    ts: new Date(tsMs).toISOString(),
    level: input.level,
    component: input.component ?? "gateway",
    event: input.event,
    summary: scrubSecrets(input.summary),
    outcome: input.outcome,
    trace_id: input.trace_id ?? currentTraceId(),
    node: process.env.NEXUS_NODE_ID ?? os.hostname(),
    agent: input.agent,
    session_id: input.session_id,
    client_message_id: input.client_message_id,
    duration_ms: input.duration_ms,
    error: scrubbedError,
    data: input.data ? (scrubObject(input.data) as Record<string, unknown>) : undefined,
  };

  try {
    const dbPath = options?.dbPath ?? nexusLogsDbPath(options?.nexusHome);
    const db = openNexusLogsDb(dbPath);
    record.id = insertRecordIntoDb(db, record);
  } catch {
    appendGatewaySpool(record, options?.nexusHome);
  }

  for (const listener of logListeners) {
    try {
      listener(record);
    } catch {
      // Never break logging if an SSE subscriber throws during disconnect.
    }
  }
  return record;
}

export function drainSpoolsIntoLogsDb(
  nexusHome = resolveNexusHome(),
  dbPath = nexusLogsDbPath(nexusHome),
): number {
  const logsDir = path.join(nexusHome, "logs");
  if (!fs.existsSync(logsDir)) return 0;
  let files: string[];
  try {
    files = fs
      .readdirSync(logsDir)
      .filter((name) => name.startsWith("spool-") && name.endsWith(".jsonl"));
  } catch {
    return 0;
  }
  if (files.length === 0) return 0;

  let drained = 0;
  const db = openNexusLogsDb(dbPath);
  for (const name of files) {
    const full = path.join(logsDir, name);
    const draining = `${full}.draining.${process.pid}.${Date.now()}`;
    try {
      fs.renameSync(full, draining);
    } catch {
      continue;
    }
    try {
      const content = fs.readFileSync(draining, "utf8");
      const lines = content.split("\n");
      db.exec("BEGIN");
      for (const line of lines) {
        const trimmed = line.trim();
        if (!trimmed) continue;
        try {
          const parsed = JSON.parse(trimmed) as Partial<StructuredLogRecord>;
          const tsMs = typeof parsed.ts_ms === "number" ? parsed.ts_ms : Date.now();
          const level = parseLogLevel(parsed.level) ?? "info";
          const rec: StructuredLogRecord = {
            v: LOG_SCHEMA_VERSION,
            ts_ms: tsMs,
            ts: typeof parsed.ts === "string" ? parsed.ts : new Date(tsMs).toISOString(),
            level,
            component: typeof parsed.component === "string" ? parsed.component : "spool",
            event: typeof parsed.event === "string" ? parsed.event : "log.spool.entry",
            summary: scrubSecrets(typeof parsed.summary === "string" ? parsed.summary : trimmed.slice(0, 500)),
            outcome: parseLogOutcome(parsed.outcome),
            trace_id: typeof parsed.trace_id === "string" ? parsed.trace_id : undefined,
            node: typeof parsed.node === "string" ? parsed.node : os.hostname(),
            agent: typeof parsed.agent === "string" ? parsed.agent : undefined,
            session_id: typeof parsed.session_id === "string" ? parsed.session_id : undefined,
            client_message_id: typeof parsed.client_message_id === "string" ? parsed.client_message_id : undefined,
            duration_ms: typeof parsed.duration_ms === "number" ? parsed.duration_ms : undefined,
            error: parsed.error,
            data: parsed.data ? (scrubObject(parsed.data) as Record<string, unknown>) : undefined,
          };
          insertRecordIntoDb(db, rec);
          drained += 1;
        } catch {
          // Skip malformed partial line from crash mid-write.
        }
      }
      db.exec("COMMIT");
    } catch {
      try { db.exec("ROLLBACK"); } catch { /* ignore */ }
    } finally {
      try { fs.unlinkSync(draining); } catch { /* ignore */ }
    }
  }
  return drained;
}

export function queryNexusLogs(
  filter: LogQueryFilter,
  options?: { dbPath?: string; nexusHome?: string; drainSpools?: boolean },
): StructuredLogRecord[] {
  const nexusHome = options?.nexusHome ?? resolveNexusHome();
  const dbPath = options?.dbPath ?? nexusLogsDbPath(nexusHome);
  if (options?.drainSpools !== false) {
    try {
      drainSpoolsIntoLogsDb(nexusHome, dbPath);
    } catch {
      // Best-effort spool drain before query.
    }
  }
  const db = openNexusLogsDb(dbPath);

  const clauses: string[] = [];
  const bindings: (string | number | null)[] = [];

  if (filter.agent?.trim()) {
    clauses.push("agent = ?");
    bindings.push(filter.agent.trim());
  }
  if (filter.minLevel) {
    clauses.push("level_rank >= ?");
    bindings.push(LEVEL_RANK[filter.minLevel] ?? 20);
  }
  if (typeof filter.sinceMs === "number") {
    clauses.push("ts_ms >= ?");
    bindings.push(filter.sinceMs);
  }
  if (typeof filter.untilMs === "number") {
    clauses.push("ts_ms <= ?");
    bindings.push(filter.untilMs);
  }
  if (filter.traceId?.trim()) {
    clauses.push("trace_id = ?");
    bindings.push(filter.traceId.trim());
  }
  if (filter.clientMessageId?.trim()) {
    clauses.push("client_message_id = ?");
    bindings.push(filter.clientMessageId.trim());
  }
  if (filter.outcome) {
    clauses.push("outcome = ?");
    bindings.push(filter.outcome);
  }
  if (typeof filter.afterId === "number") {
    clauses.push("id > ?");
    bindings.push(filter.afterId);
  }
  if (filter.components && filter.components.length > 0) {
    const clean = filter.components.map((c) => c.trim()).filter(Boolean);
    if (clean.length > 0) {
      clauses.push(`component IN (${clean.map(() => "?").join(", ")})`);
      bindings.push(...clean);
    }
  }
  if (filter.events && filter.events.length > 0) {
    const parts: string[] = [];
    for (const ev of filter.events) {
      const trimmed = ev.trim();
      if (!trimmed) continue;
      if (trimmed.includes("*")) {
        parts.push("event GLOB ?");
        bindings.push(trimmed);
      } else {
        parts.push("event = ?");
        bindings.push(trimmed);
      }
    }
    if (parts.length > 0) {
      clauses.push(`(${parts.join(" OR ")})`);
    }
  }
  if (filter.search?.trim()) {
    const like = `%${filter.search.trim().toLowerCase()}%`;
    clauses.push(
      "(LOWER(summary) LIKE ? OR LOWER(event) LIKE ? OR LOWER(COALESCE(error_json, '')) LIKE ? OR LOWER(COALESCE(data_json, '')) LIKE ? OR LOWER(COALESCE(agent, '')) LIKE ?)",
    );
    bindings.push(like, like, like, like, like);
  }

  const limit = Math.max(1, Math.min(2000, filter.limit ?? 200));
  const order = filter.ascending ? "ORDER BY id ASC" : "ORDER BY ts_ms DESC, id DESC";
  const where = clauses.length > 0 ? `WHERE ${clauses.join(" AND ")}` : "";
  const sql = `
    SELECT id, v, ts_ms, ts, level, component, event, summary,
           outcome, trace_id, node, agent, session_id, client_message_id,
           duration_ms, error_json, data_json
    FROM log_events
    ${where}
    ${order}
    LIMIT ?
  `;
  bindings.push(limit);

  const rows = db.prepare(sql).all(...bindings) as Array<Record<string, unknown>>;
  const records: StructuredLogRecord[] = rows.map((row) => ({
    id: typeof row.id === "number" ? row.id : undefined,
    v: LOG_SCHEMA_VERSION,
    ts_ms: Number(row.ts_ms ?? 0),
    ts: String(row.ts ?? ""),
    level: parseLogLevel(String(row.level ?? "info")) ?? "info",
    component: String(row.component ?? "unknown"),
    event: String(row.event ?? ""),
    summary: String(row.summary ?? ""),
    outcome: parseLogOutcome(typeof row.outcome === "string" ? row.outcome : undefined),
    trace_id: typeof row.trace_id === "string" ? row.trace_id : undefined,
    node: String(row.node ?? ""),
    agent: typeof row.agent === "string" ? row.agent : undefined,
    session_id: typeof row.session_id === "string" ? row.session_id : undefined,
    client_message_id: typeof row.client_message_id === "string" ? row.client_message_id : undefined,
    duration_ms: typeof row.duration_ms === "number" ? row.duration_ms : undefined,
    error: typeof row.error_json === "string" ? (JSON.parse(row.error_json) as LogErrorDetail) : undefined,
    data: typeof row.data_json === "string" ? (JSON.parse(row.data_json) as Record<string, unknown>) : undefined,
  }));

  if (!filter.ascending) {
    records.reverse();
  }
  return records;
}

export function parseLogQueryFromUrl(url: URL): LogQueryFilter {
  const p = url.searchParams;
  const splitList = (key: string): string[] | undefined => {
    const all = p.getAll(key).flatMap((v) => v.split(",")).map((v) => v.trim()).filter(Boolean);
    return all.length > 0 ? all : undefined;
  };
  const limitRaw = p.get("limit");
  const parsedLimit = limitRaw ? Number(limitRaw) : undefined;
  const afterIdRaw = p.get("after_id") ?? p.get("afterId");
  const parsedAfterId = afterIdRaw ? Number(afterIdRaw) : undefined;

  return {
    agent: p.get("agent")?.trim() || undefined,
    events: splitList("event"),
    minLevel: parseLogLevel(p.get("level")),
    sinceMs: parseTimeSpec(p.get("since")),
    untilMs: parseTimeSpec(p.get("until")),
    traceId: p.get("trace")?.trim() || p.get("trace_id")?.trim() || p.get("traceId")?.trim() || undefined,
    clientMessageId: p.get("message")?.trim() || p.get("client_message_id")?.trim() || undefined,
    components: splitList("component"),
    outcome: parseLogOutcome(p.get("outcome")),
    search: p.get("q")?.trim() || p.get("search")?.trim() || undefined,
    afterId: Number.isFinite(parsedAfterId) ? parsedAfterId : undefined,
    limit: Number.isFinite(parsedLimit) ? parsedLimit : 200,
    ascending: p.get("order")?.toLowerCase() === "asc",
  };
}

export function handleLogsHttpQuery(request: Request, options?: { dbPath?: string; nexusHome?: string }): Response {
  const url = new URL(request.url);
  const filter = parseLogQueryFromUrl(url);
  const items = queryNexusLogs(filter, options);
  const lastId = items.reduce((max, rec) => (rec.id && rec.id > max ? rec.id : max), filter.afterId ?? 0);
  return Response.json(
    {
      version: LOG_SCHEMA_VERSION,
      items,
      count: items.length,
      lastId,
    },
    {
      status: 200,
      headers: {
        "cache-control": "no-store",
        ...(currentTraceId() ? { [NEXUS_TRACE_HEADER]: currentTraceId()! } : {}),
      },
    },
  );
}

export function handleLogsCatalogHttp(): Response {
  return Response.json(
    {
      version: LOG_SCHEMA_VERSION,
      events: EVENT_CATALOG,
    },
    {
      status: 200,
      headers: {
        "cache-control": "no-store",
        ...(currentTraceId() ? { [NEXUS_TRACE_HEADER]: currentTraceId()! } : {}),
      },
    },
  );
}

export function handleLogsSseStream(request: Request, options?: { dbPath?: string; nexusHome?: string }): Response {
  const url = new URL(request.url);
  const filter = parseLogQueryFromUrl(url);
  const encoder = new TextEncoder();

  let pollTimer: ReturnType<typeof setInterval> | undefined;
  let keepaliveTimer: ReturnType<typeof setInterval> | undefined;
  let closed = false;
  let lastId = filter.afterId ?? 0;

  const stream = new ReadableStream<Uint8Array>({
    start(controller) {
      const cleanup = () => {
        if (closed) return;
        closed = true;
        if (pollTimer) clearInterval(pollTimer);
        if (keepaliveTimer) clearInterval(keepaliveTimer);
        try { controller.close(); } catch { /* ignore */ }
      };

      request.signal.addEventListener("abort", cleanup, { once: true });

      const pushBatch = (records: StructuredLogRecord[]) => {
        if (closed) return;
        for (const rec of records) {
          if (rec.id && rec.id > lastId) lastId = rec.id;
          const payload = `id: ${rec.id ?? 0}\nevent: log\ndata: ${JSON.stringify(rec)}\n\n`;
          try {
            controller.enqueue(encoder.encode(payload));
          } catch {
            cleanup();
            return;
          }
        }
      };

      try {
        const initial = queryNexusLogs(
          { ...filter, limit: Math.min(filter.limit ?? 100, 500) },
          options,
        );
        pushBatch(initial);
      } catch (err) {
        try {
          controller.enqueue(
            encoder.encode(`event: error\ndata: ${JSON.stringify({ error: String(err) })}\n\n`),
          );
        } catch {
          cleanup();
          return;
        }
      }

      pollTimer = setInterval(() => {
        if (closed) return;
        try {
          const next = queryNexusLogs(
            {
              ...filter,
              afterId: lastId,
              ascending: true,
              limit: 200,
            },
            { ...options, drainSpools: false },
          );
          if (next.length > 0) pushBatch(next);
        } catch {
          // Transient SQLite busy error; retry on next poll tick.
        }
      }, 500);

      keepaliveTimer = setInterval(() => {
        if (closed) return;
        try {
          controller.enqueue(encoder.encode(": keepalive\n\n"));
        } catch {
          cleanup();
        }
      }, 15_000);
    },
    cancel() {
      closed = true;
      if (pollTimer) clearInterval(pollTimer);
      if (keepaliveTimer) clearInterval(keepaliveTimer);
    },
  });

  return new Response(stream, {
    status: 200,
    headers: {
      "content-type": "text/event-stream; charset=utf-8",
      "cache-control": "no-cache, no-transform",
      connection: "keep-alive",
      "x-accel-buffering": "no",
      ...(currentTraceId() ? { [NEXUS_TRACE_HEADER]: currentTraceId()! } : {}),
    },
  });
}
