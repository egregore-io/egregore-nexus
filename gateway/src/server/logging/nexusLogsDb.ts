import { AsyncLocalStorage } from "node:async_hooks";
import { randomBytes } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import { resolveNexusHome } from "../peer/nodeIdentity";
import { gatewayPushEvents } from "../agui/pushEventsBus.mjs";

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
  { event: "daemon.ipc.call", default_level: "info", component: "daemon", description: "Daemon IPC call completed with duration_ms and trace_id." },
  { event: "daemon.binary.snapshot", default_level: "info", component: "daemon", description: "Recorded resolved nexus binary path, symlink target, mtime, and SHA-256." },
  { event: "daemon.binary.changed", default_level: "warn", component: "daemon", description: "Resolved nexus binary changed since previous snapshot." },
  { event: "agent.launch.start", default_level: "info", component: "daemon", description: "Agent spawn/launch requested." },
  { event: "agent.launch.binary_snapshot", default_level: "info", component: "daemon", description: "Resolved harness binary path, symlink target, mtime, and SHA-256." },
  { event: "agent.launch.binary_changed", default_level: "warn", component: "daemon", description: "Harness binary changed on disk since previous snapshot." },
  { event: "agent.launch.account_selected", default_level: "info", component: "daemon", description: "Account chosen for agent launch (label and env key names only)." },
  { event: "agent.launch.ok", default_level: "info", component: "daemon", description: "Agent launched and registered." },
  { event: "agent.launch.fail", default_level: "error", component: "daemon", description: "Agent launch failed with structured cause." },
  { event: "launch.ok", default_level: "info", component: "daemon", description: "Launch completed with duration_ms and trace_id." },
  { event: "launch.fail", default_level: "error", component: "daemon", description: "Launch failed with duration_ms and trace_id." },
  { event: "launch.loop_spawn", default_level: "info", component: "daemon", description: "Per-agent event loop spawned with trace_id." },
  { event: "agent.stop.start", default_level: "info", component: "daemon", description: "Agent stop requested." },
  { event: "agent.stop.ok", default_level: "info", component: "daemon", description: "Agent stopped cleanly with duration_ms." },
  { event: "agent.resume.start", default_level: "info", component: "daemon", description: "Agent resume requested." },
  { event: "agent.resume.ok", default_level: "info", component: "daemon", description: "Agent resumed and ready with duration_ms." },
  { event: "agent.resume.fail", default_level: "error", component: "daemon", description: "Agent resume failed." },
  { event: "agent.resume.readiness_blocked", default_level: "warn", component: "daemon", description: "Explicit operator resume refused while harness readiness prerequisite is unavailable." },
  { event: "agent.exit", default_level: "warn", component: "daemon", description: "Agent child process exited with exit code, signal, and scrubbed stderr tail." },
  { event: "session.offline", default_level: "warn", component: "daemon", description: "Session marked offline with explicit reason." },
  { event: "session.dead_probe", default_level: "warn", component: "daemon", description: "Dead harness/PTY liveness probe detected." },
  { event: "delivery.queue.held", default_level: "warn", component: "daemon", description: "Delivery held for non-idle/paused/rate-limited session." },
  { event: "delivery.queue.deferred", default_level: "warn", component: "daemon", description: "Repeated pre-entry delivery deferral on head-of-line obligation." },
  { event: "delivery.wake.received", default_level: "info", component: "daemon", description: "Recipient event loop woke and claimed delivery batch." },
  { event: "delivery.inject.done", default_level: "info", component: "daemon", description: "Harness turn injection completed with duration_ms." },
  { event: "delivery.confirm.tier", default_level: "info", component: "daemon", description: "Tiered delivery confirmation latency (proxy, transcript, or pact)." },
  { event: "delivery.proxy.input_seen", default_level: "info", component: "proxy", description: "Proxy observed model input for an active session." },
  { event: "delivery.proxy.error", default_level: "error", component: "proxy", description: "Proxy reported upstream or routing error." },
  { event: "delivery.proxy.ipc_error", default_level: "error", component: "proxy", description: "Proxy failed to deliver event to daemon IPC." },
  { event: "proxy.usage.observed", default_level: "info", component: "proxy", description: "Proxy observed body-free token usage for a model response." },
  { event: "proxy.quota.observed", default_level: "info", component: "proxy", description: "Proxy observed passive upstream rate-limit or quota windows." },
  { event: "proxy.route.fallback_direct", default_level: "warn", component: "daemon", description: "Agent launch fell back to direct upstream because the local proxy was unavailable." },
  { event: "recording.child.start", default_level: "info", component: "gateway", description: "Recording hook child process started." },
  { event: "recording.child.exit", default_level: "error", component: "gateway", description: "Recording hook child exited with exit code, signal, and scrubbed stderr tail." },
  { event: "recording.worker.exit", default_level: "error", component: "gateway", description: "Recorder worker process exited with exit code, signal, and scrubbed stderr tail." },
  { event: "recording.fence.exit", default_level: "error", component: "gateway", description: "Recording root kernel fence exited unexpectedly." },
  { event: "recording.write.ok", default_level: "info", component: "gateway", description: "Recording write committed with duration_ms and lag." },
  { event: "recording.write.fail", default_level: "error", component: "gateway", description: "Recording hook admission or write failed." },
  { event: "mcp_hub.tool.call", default_level: "info", component: "plugin", description: "MCP Hub tool call completed with duration_ms and outcome." },
  { event: "account.attach", default_level: "info", component: "gateway", description: "Account attached to an agent identity." },
  { event: "account.detach", default_level: "info", component: "gateway", description: "Account detached from an agent identity." },
  { event: "account.switch", default_level: "info", component: "gateway", description: "Account switched for an agent identity." },
  { event: "gateway.http.request", default_level: "info", component: "gateway", description: "Gateway HTTP API request completed with duration_ms." },
  { event: "gateway.ipc.call", default_level: "info", component: "gateway", description: "Gateway daemon IPC call completed with duration_ms." },
  { event: "gateway.ipc.summary", default_level: "info", component: "gateway", description: "Periodic rollup of routine high-frequency Gateway daemon IPC calls." },
  { event: "gateway.transport.no_route", default_level: "debug", component: "gateway", description: "Transport message had no outbound lane route." },
  { event: "gateway.im.event", default_level: "info", component: "gateway", description: "Gateway IM transport lifecycle or routing event." },
  { event: "plugin.add", default_level: "info", component: "cli", description: "Plugin installed." },
  { event: "plugin.enable", default_level: "info", component: "cli", description: "Plugin enabled." },
  { event: "plugin.disable", default_level: "info", component: "cli", description: "Plugin disabled." },
  { event: "plugin.remove", default_level: "info", component: "cli", description: "Plugin removed." },
  { event: "plugin.http.request", default_level: "info", component: "gateway", description: "Gateway dispatched plugin subprocess call." },
  { event: "plugin.http.error", default_level: "error", component: "gateway", description: "Gateway plugin subprocess failed." },
  { event: "gateway.http.error", default_level: "error", component: "gateway", description: "Gateway HTTP API returned 5xx or unexpected error." },
  { event: "gateway.relay.error", default_level: "error", component: "gateway", description: "Gateway push relay consumer or framing error." },
  { event: "install.step.start", default_level: "info", component: "installer", description: "Install or update step started." },
  { event: "install.step.ok", default_level: "info", component: "installer", description: "Install or update step completed." },
  { event: "install.step.fail", default_level: "error", component: "installer", description: "Install or update step failed." },
  { event: "lens.bridge.invoke_slow", default_level: "warn", component: "lens", description: "Lens Python bridge command exceeded slow threshold." },
  { event: "lens.bridge.invoke_timeout", default_level: "error", component: "lens", description: "Lens Python bridge command timed out." },
  { event: "lens.bridge.queue_full", default_level: "error", component: "lens", description: "Lens invoke queue saturated." },
  { event: "lens.delivery.transition", default_level: "info", component: "lens", description: "Lens outgoing message delivery state transition." },
  { event: "log.dropped", default_level: "error", component: "daemon", description: "Low-priority log events dropped under writer backpressure." },
  { event: "log.retention.run", default_level: "info", component: "daemon", description: "Automatic tiered log retention pass completed (3d debug/info, 30d warn/error) with incremental vacuum." },
  { event: "agent.crash.detected", default_level: "error", component: "daemon", description: "Dead harness process detected; runtime moved to stopped/offline." },
  { event: "agent.crash.auto_resume.ok", default_level: "info", component: "daemon", description: "Crashed agent session auto-resumed cleanly." },
  { event: "agent.crash.auto_resume.retry", default_level: "warn", component: "daemon", description: "Crashed agent session auto-resume attempt failed; retrying with backoff." },
  { event: "agent.crash.auto_resume.exhausted", default_level: "error", component: "daemon", description: "Crashed agent session auto-resume retries exhausted." },
  { event: "presence.reconcile.drift", default_level: "warn", component: "daemon", description: "Periodic registry reconciliation repaired presence, os_pid, or mux adoption drift." },
  { event: "agents.doctor.run", default_level: "info", component: "daemon", description: "Registry truth check compared stored state against observed processes and prompt readiness." },
  { event: "agent.quota_exhausted", default_level: "warn", component: "daemon", description: "Agent hit provider quota or rate limit (TUI screen or proxy error); presence set to quota_exhausted." },
  { event: "agent.quota_exhausted.cleared", default_level: "info", component: "daemon", description: "Agent quota exhaustion cleared after prompt recovery or successful upstream usage." },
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
    case "ok":
    case "accepted":
    case "delivered": return "ok";
    case "fail":
    case "failed":
    case "error":
    case "rejected": return "fail";
    case "retry":
    case "retried": return "retry";
    case "skip":
    case "skipped": return "skip";
    case "held":
    case "queued":
    case "uncertain":
    case "deferred": return "held";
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
  /\b(authorization|cookie|set-cookie|x-nexus-csrf|x-nexus-client-key|x-nexus-local-ipc-token|x-nexus-hub-grant-proof|api[-_]?key|access[-_]?token|refresh[-_]?token|client[-_]?secret)\s*[:=]\s*[^\s,;'"}\]]+/gi,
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
  return path.join(nexusHome, "logs", "gateway-log-journal.jsonl");
}

function resolveLogsDir(options?: { dbPath?: string; nexusHome?: string }): string {
  if (options?.nexusHome) return path.join(options.nexusHome, "logs");
  if (options?.dbPath) return path.dirname(options.dbPath);
  return path.join(resolveNexusHome(), "logs");
}

function resolveJournalPath(options?: { dbPath?: string; nexusHome?: string }): string {
  if (options?.dbPath && options.dbPath.endsWith(".jsonl")) return options.dbPath;
  return path.join(resolveLogsDir(options), "gateway-log-journal.jsonl");
}

const nextIdByLogsDir = new Map<string, number>();
type LogListener = (record: StructuredLogRecord) => void;
const logListeners = new Set<LogListener>();

export function subscribeGatewayLogs(listener: LogListener): () => void {
  logListeners.add(listener);
  return () => {
    logListeners.delete(listener);
  };
}

export function closeNexusLogsDbForTest(dbPath?: string): void {
  if (dbPath) {
    nextIdByLogsDir.delete(path.dirname(dbPath));
    return;
  }
  nextIdByLogsDir.clear();
}

function allocateLogId(logsDir: string): number {
  const next = (nextIdByLogsDir.get(logsDir) ?? 0) + 1;
  nextIdByLogsDir.set(logsDir, next);
  return next;
}

function appendGatewaySpool(record: StructuredLogRecord, logsDir: string): void {
  try {
    fs.mkdirSync(logsDir, { recursive: true, mode: 0o700 });
    fs.appendFileSync(path.join(logsDir, "spool-gateway.jsonl"), `${JSON.stringify(record)}\n`, {
      mode: 0o600,
    });
  } catch (error) {
    process.stderr.write(
      `[gateway:logs] failed to append gateway log spool: ${error instanceof Error ? error.message : String(error)}\n`,
    );
  }
}

function parseJsonlRecords(filePath: string): StructuredLogRecord[] {
  if (!fs.existsSync(filePath)) return [];
  let content: string;
  try {
    content = fs.readFileSync(filePath, "utf8");
  } catch {
    return [];
  }
  const out: StructuredLogRecord[] = [];
  for (const line of content.split("\n")) {
    const trimmed = line.trim();
    if (!trimmed) continue;
    try {
      const parsed = JSON.parse(trimmed) as Partial<StructuredLogRecord>;
      const tsMs = typeof parsed.ts_ms === "number" ? parsed.ts_ms : Date.now();
      const level = parseLogLevel(parsed.level) ?? "info";
      out.push({
        id: typeof parsed.id === "number" ? parsed.id : undefined,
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
      });
    } catch {
      // Skip malformed partial line from crash mid-write.
    }
  }
  return out;
}

function matchesLogFilter(rec: StructuredLogRecord, filter: LogQueryFilter): boolean {
  if (filter.agent?.trim() && rec.agent !== filter.agent.trim()) return false;
  if (filter.minLevel && (LEVEL_RANK[rec.level] ?? 20) < (LEVEL_RANK[filter.minLevel] ?? 20)) return false;
  if (typeof filter.sinceMs === "number" && rec.ts_ms < filter.sinceMs) return false;
  if (typeof filter.untilMs === "number" && rec.ts_ms > filter.untilMs) return false;
  if (filter.traceId?.trim() && rec.trace_id !== filter.traceId.trim()) return false;
  if (filter.clientMessageId?.trim() && rec.client_message_id !== filter.clientMessageId.trim()) return false;
  if (filter.outcome && rec.outcome !== filter.outcome) return false;
  if (typeof filter.afterId === "number" && (rec.id ?? 0) <= filter.afterId) return false;
  if (filter.components && filter.components.length > 0) {
    const allowed = new Set(filter.components.map((c) => c.trim()).filter(Boolean));
    if (allowed.size > 0 && !allowed.has(rec.component)) return false;
  }
  if (filter.events && filter.events.length > 0) {
    const patterns = filter.events.map((e) => e.trim()).filter(Boolean);
    if (patterns.length > 0 && !patterns.some((pat) => eventMatchesGlob(rec.event, pat))) return false;
  }
  if (filter.search?.trim()) {
    const needle = filter.search.trim().toLowerCase();
    const haystack = [
      rec.summary,
      rec.event,
      rec.agent ?? "",
      rec.error ? JSON.stringify(rec.error) : "",
      rec.data ? JSON.stringify(rec.data) : "",
    ]
      .join("\n")
      .toLowerCase();
    if (!haystack.includes(needle)) return false;
  }
  return true;
}

function buildGatewayLogRecord(input: EmitLogInput): StructuredLogRecord {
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
  return {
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
}

function notifyLogListeners(record: StructuredLogRecord): void {
  for (const listener of logListeners) {
    try {
      listener(record);
    } catch {
      // Never break logging if an SSE subscriber throws during disconnect.
    }
  }
}

export type LogVerbosityMode = "errors" | "everything";

function parseLogVerbosityMode(raw: string | null | undefined): LogVerbosityMode | null {
  const s = (raw ?? "").trim().toLowerCase();
  if (s === "errors" || s === "errors_only" || s === "errors-only" || s === "error") return "errors";
  if (s === "everything" || s === "all" || s === "info") return "everything";
  return null;
}

/**
 * Seed runtime log mode from persisted `$NEXUS_HOME/log-mode` or explicit packaging
 * `RELEASE-CHANNEL` stamp (only `released`/`release`/`stable` defaults to `errors`).
 * Called at boot so Gateway honors saved/channel defaults even before the first push frame.
 */
export function seedRuntimeLogModeFromDisk(
  nexusHome = resolveNexusHome(),
  channelStampPath?: string,
): LogVerbosityMode {
  try {
    const raw = fs.readFileSync(path.join(nexusHome, "log-mode"), "utf8");
    const parsed = parseLogVerbosityMode(raw);
    if (parsed) {
      runtimeLogMode = parsed;
      return parsed;
    }
  } catch {
    // Absent override -> fall through to explicit packaging channel stamp.
  }
  const candidates = channelStampPath
    ? [channelStampPath]
    : [
        path.resolve(path.dirname(process.argv[1] || "."), "..", "..", "RELEASE-CHANNEL"),
        path.resolve(path.dirname(process.argv[1] || "."), "..", "RELEASE-CHANNEL"),
      ];
  for (const candidate of candidates) {
    try {
      const ch = fs.readFileSync(candidate, "utf8").trim().toLowerCase();
      if (ch === "released" || ch === "release" || ch === "stable") {
        runtimeLogMode = "errors";
        return "errors";
      }
      if (ch) {
        runtimeLogMode = "everything";
        return "everything";
      }
    } catch {
      // Unstamped build -> everything.
    }
  }
  runtimeLogMode = "everything";
  return "everything";
}

let runtimeLogMode: LogVerbosityMode | "unset" = "unset";
seedRuntimeLogModeFromDisk();

export function setRuntimeLogMode(mode: LogVerbosityMode | "unset"): void {
  runtimeLogMode = mode;
}

export function getRuntimeLogMode(): LogVerbosityMode | "unset" {
  return runtimeLogMode;
}

export function isErrorsOnlyMode(): boolean {
  return runtimeLogMode === "errors";
}

gatewayPushEvents.registerLogSettingsChangedHandler((payload) => {
  if (payload?.mode === "errors" || payload?.mode === "everything") {
    runtimeLogMode = payload.mode;
  }
});

export function emitGatewayLog(
  input: EmitLogInput,
  options?: { dbPath?: string; nexusHome?: string },
): StructuredLogRecord | null {
  if (runtimeLogMode === "errors" && input.level !== "error") {
    return null;
  }
  const logsDir = resolveLogsDir(options);
  const record = buildGatewayLogRecord(input);
  record.id = allocateLogId(logsDir);
  appendGatewaySpool(record, logsDir);
  notifyLogListeners(record);
  return record;
}

export function emitGatewayLogBatch(
  inputs: EmitLogInput[],
  options?: { dbPath?: string; nexusHome?: string },
): StructuredLogRecord[] {
  const filtered =
    runtimeLogMode === "errors"
      ? inputs.filter((input) => input.level === "error")
      : inputs;
  if (filtered.length === 0) return [];
  const logsDir = resolveLogsDir(options);
  const records = filtered.map((input) => {
    const rec = buildGatewayLogRecord(input);
    rec.id = allocateLogId(logsDir);
    return rec;
  });
  for (const record of records) {
    appendGatewaySpool(record, logsDir);
  }
  for (const record of records) {
    notifyLogListeners(record);
  }
  return records;
}

/**
 * Compatibility hook retained for existing callers.
 *
 * Under T-1868, the Rust daemon is the sole owner/drainer of `$NEXUS_HOME/logs/spool-*.jsonl`
 * into authoritative `logs.db`. Gateway MUST NEVER rename or unlink spool files, or it would
 * race with and steal records from the daemon's spool drainer.
 */
export function drainSpoolsIntoLogsDb(
  _nexusHome = resolveNexusHome(),
  _dbPath = nexusLogsDbPath(_nexusHome),
): number {
  return 0;
}

export function queryNexusLogs(
  filter: LogQueryFilter,
  options?: { dbPath?: string; nexusHome?: string; drainSpools?: boolean },
): StructuredLogRecord[] {
  const nexusHome = options?.nexusHome ?? resolveNexusHome();
  const logsDir = resolveLogsDir({ dbPath: options?.dbPath, nexusHome });
  const journalPath = resolveJournalPath({ dbPath: options?.dbPath, nexusHome });

  const all: StructuredLogRecord[] = [];
  all.push(...parseJsonlRecords(journalPath));
  if (fs.existsSync(logsDir)) {
    try {
      const spoolFiles = fs
        .readdirSync(logsDir)
        .filter((name) => name.startsWith("spool-") && name.endsWith(".jsonl"))
        .sort();
      for (const name of spoolFiles) {
        all.push(...parseJsonlRecords(path.join(logsDir, name)));
      }
    } catch {
      // Ignore transient directory read errors.
    }
  }

  let seq = 0;
  const normalized = all.map((rec) => {
    seq += 1;
    const id = typeof rec.id === "number" && rec.id > 0 ? rec.id : seq;
    return { ...rec, id };
  });

  const filtered = normalized.filter((rec) => matchesLogFilter(rec, filter));
  const limit = Math.max(1, Math.min(2000, filter.limit ?? 200));
  if (filter.ascending) {
    filtered.sort((a, b) => (a.id ?? 0) - (b.id ?? 0));
    return filtered.slice(0, limit);
  }
  filtered.sort((a, b) => (b.ts_ms - a.ts_ms) || ((b.id ?? 0) - (a.id ?? 0)));
  const top = filtered.slice(0, limit);
  top.reverse();
  return top;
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

  let unsubscribe: (() => void) | undefined;
  let keepaliveTimer: ReturnType<typeof setInterval> | undefined;
  let closed = false;
  let lastId = filter.afterId ?? 0;

  const stream = new ReadableStream<Uint8Array>({
    start(controller) {
      const cleanup = () => {
        if (closed) return;
        closed = true;
        unsubscribe?.();
        unsubscribe = undefined;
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

      // Event-driven live log delivery (zero polling).
      unsubscribe = subscribeGatewayLogs((rec) => {
        if (closed) return;
        if (rec.id && rec.id <= lastId) return;
        if (!matchesLogFilter(rec, { ...filter, afterId: lastId })) return;
        pushBatch([rec]);
      });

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
      unsubscribe?.();
      unsubscribe = undefined;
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

export const MAX_INGEST_BATCH = 500;
export const MAX_INGEST_BYTES = 1024 * 1024; // 1 MiB

function normalizeIngestComponent(raw: unknown): string {
  const cleaned = typeof raw === "string"
    ? raw.trim().toLowerCase().replace(/[^a-z0-9._-]+/g, "_").replace(/^\.+|\.+$/g, "")
    : "";
  if (!cleaned) return "ingest.unknown";
  if (cleaned === "lens") return "lens.app";
  if (cleaned.startsWith("lens.") || cleaned.startsWith("ingest.")) {
    const suffix = cleaned.slice(cleaned.indexOf(".") + 1).replace(/^\.+/, "");
    if (suffix) return cleaned.slice(0, 64);
    return cleaned.startsWith("lens.") ? "lens.app" : "ingest.unknown";
  }
  return `ingest.${cleaned}`.slice(0, 64);
}

async function readBoundedIngestBody(
  request: Request,
  maxBytes: number,
): Promise<{ tooLarge: true } | { tooLarge: false; text: string }> {
  const contentLength = Number(request.headers.get("content-length") ?? "");
  if (Number.isFinite(contentLength) && contentLength > maxBytes) {
    return { tooLarge: true };
  }
  if (!request.body) {
    return { tooLarge: false, text: "" };
  }
  const reader = request.body.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      if (!value) continue;
      total += value.byteLength;
      if (total > maxBytes) {
        try {
          await reader.cancel();
        } catch {
          // Ignore cancel errors on already-closed streams.
        }
        return { tooLarge: true };
      }
      chunks.push(value);
    }
  } finally {
    reader.releaseLock();
  }
  const merged = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    merged.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return { tooLarge: false, text: new TextDecoder().decode(merged) };
}

/**
 * Ingest structured log records (e.g. from Lens log bridge) into unified `$NEXUS_HOME/logs/logs.db`.
 * Accepts `{ records: EmitLogInput[] }` or a single `EmitLogInput` object.
 * Enforces a 1 MiB body cap, max 500 records per batch, and restricts `component` to `lens.*` or `ingest.*`.
 */
export async function handleLogsHttpIngest(
  request: Request,
  options?: { dbPath?: string; nexusHome?: string },
): Promise<Response> {
  const bodyRead = await readBoundedIngestBody(request, MAX_INGEST_BYTES);
  if (bodyRead.tooLarge) {
    return new Response(
      JSON.stringify({
        error: {
          code: "payload_too_large",
          message: `ingest payload exceeds ${MAX_INGEST_BYTES} byte limit`,
        },
      }),
      { status: 413, headers: { "content-type": "application/json" } },
    );
  }
  let raw: unknown;
  try {
    raw = JSON.parse(bodyRead.text);
  } catch {
    return new Response(
      JSON.stringify({ error: { code: "bad_request", message: "invalid JSON body" } }),
      { status: 400, headers: { "content-type": "application/json" } },
    );
  }
  const list = Array.isArray(raw)
    ? raw
    : raw && typeof raw === "object" && Array.isArray((raw as { records?: unknown }).records)
      ? (raw as { records: unknown[] }).records
      : raw && typeof raw === "object"
        ? [raw]
        : null;
  if (!list) {
    return new Response(
      JSON.stringify({ error: { code: "bad_request", message: "expected record or { records: [...] }" } }),
      { status: 400, headers: { "content-type": "application/json" } },
    );
  }
  if (list.length > MAX_INGEST_BATCH) {
    return new Response(
      JSON.stringify({ error: { code: "bad_request", message: `batch exceeds ${MAX_INGEST_BATCH} records` } }),
      { status: 400, headers: { "content-type": "application/json" } },
    );
  }

  const batch: EmitLogInput[] = [];
  for (const item of list) {
    if (!item || typeof item !== "object" || Array.isArray(item)) continue;
    const obj = item as Record<string, unknown>;
    const event = typeof obj.event === "string" && obj.event.trim() ? obj.event.trim().slice(0, 128) : "";
    if (!event) continue;
    const level = parseLogLevel(typeof obj.level === "string" ? obj.level : "info") ?? "info";
    const component = normalizeIngestComponent(obj.component);
    const summary = typeof obj.summary === "string" && obj.summary.trim()
      ? obj.summary.trim().slice(0, 500)
      : event;
    const outcome = parseLogOutcome(typeof obj.outcome === "string" ? obj.outcome : undefined);
    const traceId = sanitizeTraceId(typeof obj.trace_id === "string" ? obj.trace_id : (typeof obj.traceId === "string" ? obj.traceId : undefined));
    const agent = typeof obj.agent === "string" && obj.agent.trim() ? obj.agent.trim().slice(0, 128) : undefined;
    const sessionId = typeof obj.session_id === "string" && obj.session_id.trim()
      ? obj.session_id.trim().slice(0, 128)
      : (typeof obj.sessionId === "string" && obj.sessionId.trim() ? obj.sessionId.trim().slice(0, 128) : undefined);
    const clientMessageId = typeof obj.client_message_id === "string" && obj.client_message_id.trim()
      ? obj.client_message_id.trim().slice(0, 128)
      : (typeof obj.clientMessageId === "string" && obj.clientMessageId.trim() ? obj.clientMessageId.trim().slice(0, 128) : undefined);
    const durationMs = typeof obj.duration_ms === "number" && Number.isFinite(obj.duration_ms)
      ? Math.max(0, Math.round(obj.duration_ms))
      : undefined;
    const errorObj = obj.error && typeof obj.error === "object" && !Array.isArray(obj.error)
      ? (obj.error as Record<string, unknown>)
      : undefined;
    const error: LogErrorDetail | undefined = errorObj
      ? {
          kind: typeof errorObj.kind === "string" && errorObj.kind ? errorObj.kind : "error",
          code: typeof errorObj.code === "string" ? errorObj.code : undefined,
          message: typeof errorObj.message === "string" ? errorObj.message : summary,
          http_status: typeof errorObj.http_status === "number" ? errorObj.http_status : undefined,
          stderr_tail: typeof errorObj.stderr_tail === "string" ? errorObj.stderr_tail : undefined,
          cause: typeof errorObj.cause === "string" ? errorObj.cause : undefined,
        }
      : undefined;
    const data = obj.data && typeof obj.data === "object" && !Array.isArray(obj.data)
      ? (obj.data as Record<string, unknown>)
      : undefined;

    batch.push({
      level,
      component,
      event,
      summary,
      outcome,
      trace_id: traceId,
      agent,
      session_id: sessionId,
      client_message_id: clientMessageId,
      duration_ms: durationMs,
      error,
      data,
    });
  }

  emitGatewayLogBatch(batch, options);

  return new Response(JSON.stringify({ ok: true, accepted: batch.length }), {
    status: 200,
    headers: {
      "content-type": "application/json",
      ...(currentTraceId() ? { [NEXUS_TRACE_HEADER]: currentTraceId()! } : {}),
    },
  });
}
