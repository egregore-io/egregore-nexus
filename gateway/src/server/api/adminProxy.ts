import fs from "node:fs";
import path from "node:path";
import { callDaemonQuery, GATEWAY_SERVICE_IPC_CALLER } from "../daemon/ipc";
import {
  nexusLogsDbPath,
  queryNexusLogs,
  type LogQueryFilter,
} from "../logging/nexusLogsDb";
import { resolveNexusHome } from "../peer/nodeIdentity";
import {
  findEnabledPluginByCapability,
  listPluginOwnedFileNames,
  resolvePluginStateDir,
} from "../registry/pluginLookup";

export type ProxyActivityBucketSize = "5m" | "30m" | "1h";
export type ProxyEffectiveMode = "auto" | "strict" | "disabled";
export type ProxyFallbackMode = "direct_on_unavailable" | "fail_closed" | "disabled";
export type ProxyRuntimeStatus = "active" | "configured" | "not_configured";

const BUCKET_MS_BY_SIZE: Record<ProxyActivityBucketSize, number> = {
  "5m": 5 * 60_000,
  "30m": 30 * 60_000,
  "1h": 60 * 60_000,
};

const HARNESS_ROUTE_DIRS: ReadonlyArray<{ dir: string; harness: string; envKey: string }> = [
  { dir: "claude-proxy-routes", harness: "claude", envKey: "NEXUS_PROXY_CLAUDE_ENABLED" },
  { dir: "codex-proxy-routes", harness: "codex", envKey: "NEXUS_PROXY_CODEX_ENABLED" },
  { dir: "agy-proxy-routes", harness: "antigravity", envKey: "NEXUS_PROXY_AGY_ENABLED" },
  { dir: "opencode-proxy-routes", harness: "opencode", envKey: "NEXUS_PROXY_OPENCODE_ENABLED" },
  { dir: "hermes-proxy-routes", harness: "hermes", envKey: "NEXUS_PROXY_HERMES_ENABLED" },
  { dir: "pi-proxy-routes", harness: "pi", envKey: "NEXUS_PROXY_PI_ENABLED" },
];

const ALLOWED_UPSTREAM_PROTOCOLS = new Set([
  "anthropic.messages",
  "openai.responses",
  "google.cloudcode",
  "openai.chat",
]);

const MAX_ROUTE_FILES_PER_HARNESS = 512;
const MAX_ROUTE_FILE_BYTES = 64 * 1024;
const MAX_PROXY_CONFIG_BYTES = 128 * 1024;
const DEFAULT_WINDOW_HOURS = 24;
const MAX_WINDOW_HOURS = 24;
const MAX_BUCKETS = 288;

export interface ProxyActivityPoint {
  start: string;
  count: number;
  errors: number;
}

export interface ProxySessionRouteSummary {
  sessionId: string;
  agentId: string | null;
  agentName: string | null;
  harness: string;
  accountRef: string | null;
  active: boolean;
  witnessed: boolean;
  startedAt: string | null;
  lastRequestAt: string | null;
  requestCount: number;
  errorCount: number;
}

export interface AdminProxyActivityResponse {
  windowHours: number;
  bucket: ProxyActivityBucketSize;
  start: string;
  end: string;
  proxyStatus: ProxyRuntimeStatus;
  requestsTotal: number;
  errorsTotal: number;
  points: ProxyActivityPoint[];
  routes: ProxySessionRouteSummary[];
}

export interface ProxyHarnessPolicySummary {
  harness: string;
  mode: ProxyEffectiveMode;
}

export interface ProxyPolicyRule {
  id: string;
  title: string;
  summary: string;
  readOnly: true;
}

export interface AdminProxyPolicyResponse {
  mode: ProxyEffectiveMode;
  fallbackMode: ProxyFallbackMode;
  proxyConfigured: boolean;
  configuredProtocols: string[];
  workspaceTools: {
    mode: "local";
    summary: string;
  };
  accountRouting: {
    mode: "bound_at_launch";
    summary: string;
    immutablePerSession: true;
  };
  secretRedaction: {
    enabled: boolean;
    bodyFreeTelemetry: boolean;
  };
  harnesses: ProxyHarnessPolicySummary[];
  rules: ProxyPolicyRule[];
}

export interface ProxyLiveRuntimeLike {
  runtimeId?: string | null;
  sessionId?: string | null;
  agentId?: string | null;
  name?: string | null;
  harness?: string | null;
  active?: boolean;
  stoppedAt?: number | null;
  startedAt?: number | null;
  remote?: boolean;
}

export interface ProxyMemberLike {
  agentId?: string | null;
  sessionId?: string | null;
  name?: string | null;
  remote?: boolean;
}

export interface ProxyActivityLogRecord {
  id?: number;
  ts_ms: number;
  event: string;
  agent?: string | null;
  session_id?: string | null;
}

export interface QueryProxyActivityOptions {
  nexusHome?: string;
  logsDbPath?: string;
  windowHours?: number;
  bucket?: ProxyActivityBucketSize;
  agentId?: string;
  nowMs?: number;
  runtimes?: readonly ProxyLiveRuntimeLike[];
  members?: readonly ProxyMemberLike[];
  /** Optional seam overriding `local.logs.query` daemon IPC lookup (for tests). */
  queryLogs?: (query: LogQueryFilter) => Promise<readonly ProxyActivityLogRecord[]>;
}

export interface QueryProxyPolicyOptions {
  nexusHome?: string;
  env?: NodeJS.ProcessEnv;
}

export function parseProxyActivityBucket(
  raw: string | undefined,
): ProxyActivityBucketSize | null {
  if (!raw || !raw.trim()) return "30m";
  const clean = raw.trim().toLowerCase();
  if (clean === "5m" || clean === "30m" || clean === "1h") return clean;
  return null;
}

function clampWindowHours(raw: number | undefined): number {
  if (typeof raw !== "number" || !Number.isFinite(raw)) return DEFAULT_WINDOW_HOURS;
  return Math.max(1, Math.min(MAX_WINDOW_HOURS, Math.trunc(raw)));
}

function normalizeIsoTimestamp(raw: number | null | undefined): string | null {
  if (typeof raw !== "number" || !Number.isFinite(raw) || raw <= 0) return null;
  const ms = raw < 10_000_000_000 ? raw * 1000 : raw;
  return new Date(ms).toISOString();
}

function readRegularJsonFile(filePath: string, maxBytes: number): Record<string, unknown> | null {
  try {
    const stat = fs.lstatSync(filePath);
    if (!stat.isFile() || stat.isSymbolicLink() || stat.size > maxBytes) return null;
    const raw = fs.readFileSync(filePath, "utf8");
    const parsed = JSON.parse(raw) as unknown;
    return parsed && typeof parsed === "object" && !Array.isArray(parsed)
      ? (parsed as Record<string, unknown>)
      : null;
  } catch {
    return null;
  }
}

interface ProxyConfigInspection {
  configured: boolean;
  configuredProtocols: string[];
}

const PROXY_ROUTING_CAPABILITY = "proxy.routing";

export function inspectProxyConfig(nexusHome: string): ProxyConfigInspection {
  const record = findEnabledPluginByCapability(nexusHome, PROXY_ROUTING_CAPABILITY);
  if (!record) {
    return { configured: false, configuredProtocols: [] };
  }
  const stateDir = resolvePluginStateDir(nexusHome, record);
  if (!stateDir) {
    return { configured: false, configuredProtocols: [] };
  }
  const ownedFiles = listPluginOwnedFileNames(record);
  const candidates: string[] = [];
  for (const rel of ownedFiles) {
    if (!rel.endsWith(".json") || rel.includes("..") || path.isAbsolute(rel)) {
      continue;
    }
    candidates.push(path.join(stateDir, rel));
  }
  for (const configPath of candidates) {
    const parsed = readRegularJsonFile(configPath, MAX_PROXY_CONFIG_BYTES);
    if (!parsed) continue;
    const protocols: string[] = [];
    const upstreams = parsed.upstreams;
    if (upstreams && typeof upstreams === "object" && !Array.isArray(upstreams)) {
      for (const key of Object.keys(upstreams as Record<string, unknown>)) {
        if (ALLOWED_UPSTREAM_PROTOCOLS.has(key)) {
          protocols.push(key);
        }
      }
    }
    protocols.sort();
    return { configured: true, configuredProtocols: protocols };
  }
  return { configured: false, configuredProtocols: [] };
}

interface PersistedRouteMeta {
  sessionId: string;
  runtimeId: string;
  agentId: string | null;
  harness: string;
  accountRef: string | null;
  witnessed: boolean;
  mtimeMs: number;
}

function readPersistedProxyRoutes(nexusHome: string): PersistedRouteMeta[] {
  const runtimeDir = path.join(nexusHome, "runtime");
  const out: PersistedRouteMeta[] = [];
  for (const spec of HARNESS_ROUTE_DIRS) {
    const dirPath = path.join(runtimeDir, spec.dir);
    let entries: fs.Dirent[];
    try {
      const dirStat = fs.lstatSync(dirPath);
      if (!dirStat.isDirectory() || dirStat.isSymbolicLink()) continue;
      entries = fs.readdirSync(dirPath, { withFileTypes: true });
    } catch {
      continue;
    }
    let count = 0;
    for (const entry of entries) {
      if (count >= MAX_ROUTE_FILES_PER_HARNESS) break;
      if (!entry.isFile() || entry.isSymbolicLink() || !entry.name.endsWith(".json")) continue;
      count += 1;
      const fullPath = path.join(dirPath, entry.name);
      const parsed = readRegularJsonFile(fullPath, MAX_ROUTE_FILE_BYTES);
      if (!parsed) continue;
      const sessionId = typeof parsed.sessionId === "string" ? parsed.sessionId.trim() : "";
      if (!sessionId) continue;
      const runtimeId =
        typeof parsed.runtimeId === "string" && parsed.runtimeId.trim()
          ? parsed.runtimeId.trim()
          : sessionId;
      const agentId =
        typeof parsed.agentId === "string" && parsed.agentId.trim()
          ? parsed.agentId.trim()
          : null;
      const accountRef =
        typeof parsed.accountRef === "string" && parsed.accountRef.trim()
          ? parsed.accountRef.trim()
          : null;
      const witnessed =
        typeof parsed.firstRequestWitnessId === "string" &&
        parsed.firstRequestWitnessId.trim().length > 0;
      let mtimeMs = 0;
      try {
        mtimeMs = fs.lstatSync(fullPath).mtimeMs;
      } catch {
        mtimeMs = 0;
      }
      out.push({
        sessionId,
        runtimeId,
        agentId,
        harness: spec.harness,
        accountRef,
        witnessed,
        mtimeMs,
      });
    }
  }
  return out;
}

function trimEnv(env: NodeJS.ProcessEnv, key: string): string {
  const raw = env[key];
  return typeof raw === "string" ? raw.trim().toLowerCase() : "";
}

function isDisabledValue(val: string): boolean {
  return val === "0" || val === "false" || val === "off" || val === "no";
}

function isTruthyValue(val: string): boolean {
  return val === "1" || val === "true" || val === "yes" || val === "on";
}

export function resolveEffectiveProxyPolicy(
  opts: QueryProxyPolicyOptions = {},
): AdminProxyPolicyResponse {
  const nexusHome = opts.nexusHome ?? resolveNexusHome();
  const env = opts.env ?? process.env;
  const configInfo = inspectProxyConfig(nexusHome);

  const globalEnabledRaw = trimEnv(env, "NEXUS_PROXY_ENABLED");
  const globalDisabled = isDisabledValue(globalEnabledRaw);
  const globalStrict = isTruthyValue(trimEnv(env, "NEXUS_PROXY_STRICT"));

  const mode: ProxyEffectiveMode = globalDisabled
    ? "disabled"
    : globalStrict
      ? "strict"
      : "auto";

  const fallbackMode: ProxyFallbackMode =
    mode === "disabled"
      ? "disabled"
      : mode === "strict"
        ? "fail_closed"
        : "direct_on_unavailable";

  const harnesses: ProxyHarnessPolicySummary[] = HARNESS_ROUTE_DIRS.map((spec) => {
    if (globalDisabled) {
      return { harness: spec.harness, mode: "disabled" };
    }
    const perHarness = trimEnv(env, spec.envKey);
    if (isDisabledValue(perHarness)) {
      return { harness: spec.harness, mode: "disabled" };
    }
    if (globalStrict || isTruthyValue(perHarness)) {
      return { harness: spec.harness, mode: "strict" };
    }
    return { harness: spec.harness, mode: "auto" };
  });

  const rules: ProxyPolicyRule[] = [
    {
      id: "account_binding",
      title: "Account routing",
      summary: "Routing follows the account chosen when the session started.",
      readOnly: true,
    },
    {
      id: "workspace_tools",
      title: "Workspace tools",
      summary: "Workspace tools run locally; the proxy observes model traffic without executing tools.",
      readOnly: true,
    },
    {
      id: "fallback",
      title: "Proxy availability",
      summary:
        fallbackMode === "fail_closed"
          ? "Strict mode: launches refuse if the proxy is unavailable."
          : fallbackMode === "disabled"
            ? "Proxy routing is disabled by NEXUS_PROXY_ENABLED=0."
            : "Automatic mode: launches route through the proxy when ready and fall back to direct upstream if unavailable.",
      readOnly: true,
    },
    {
      id: "telemetry_redaction",
      title: "Body-free telemetry",
      summary: "Proxy activity and usage events omit prompt text, replies, tokens, and upstream credentials.",
      readOnly: true,
    },
  ];

  return {
    mode,
    fallbackMode,
    proxyConfigured: configInfo.configured,
    configuredProtocols: configInfo.configuredProtocols,
    workspaceTools: {
      mode: "local",
      summary: "Handled locally",
    },
    accountRouting: {
      mode: "bound_at_launch",
      summary: "Bound at launch",
      immutablePerSession: true,
    },
    secretRedaction: {
      enabled: true,
      bodyFreeTelemetry: true,
    },
    harnesses,
    rules,
  };
}

interface SessionTrafficCounter {
  requests: number;
  errors: number;
  lastRequestMs: number;
  agentId: string | null;
}

interface DaemonLogsQueryResponse {
  items?: ReadonlyArray<{
    id?: number | null;
    ts_ms?: number;
    tsMs?: number;
    event?: string;
    agent?: string | null;
    session_id?: string | null;
    sessionId?: string | null;
  }>;
}

async function queryDaemonLogsPage(
  query: LogQueryFilter,
  nexusHome: string,
): Promise<ProxyActivityLogRecord[] | null> {
  try {
    const res = await callDaemonQuery<DaemonLogsQueryResponse>(
      "local.logs.query",
      {
        events: query.events,
        sinceMs: query.sinceMs,
        untilMs: query.untilMs,
        ...(query.agent ? { agent: query.agent } : {}),
        ...(query.afterId !== undefined ? { afterId: query.afterId } : {}),
        ascending: query.ascending ?? true,
        limit: query.limit,
        drainSpools: true,
      },
      GATEWAY_SERVICE_IPC_CALLER,
      { nexusHome },
    );
    const items = Array.isArray(res?.items) ? res.items : [];
    return items.map((item, idx) => ({
      id: typeof item.id === "number" ? item.id : idx + 1,
      ts_ms: Number(item.ts_ms ?? item.tsMs ?? 0),
      event: String(item.event ?? ""),
      agent: item.agent ?? null,
      session_id: item.session_id ?? item.sessionId ?? null,
    }));
  } catch {
    return null;
  }
}

export async function queryAdminProxyActivity(
  opts: QueryProxyActivityOptions = {},
): Promise<AdminProxyActivityResponse> {
  const nexusHome = opts.nexusHome ?? resolveNexusHome();
  const dbPath = opts.logsDbPath ?? nexusLogsDbPath(nexusHome);
  const windowHours = clampWindowHours(opts.windowHours);
  const bucket: ProxyActivityBucketSize = opts.bucket ?? "30m";
  const bucketMs = BUCKET_MS_BY_SIZE[bucket];
  const endMs =
    typeof opts.nowMs === "number" && Number.isFinite(opts.nowMs)
      ? Math.trunc(opts.nowMs)
      : Date.now();
  const rawBuckets = Math.ceil((windowHours * 60 * 60_000) / bucketMs);
  const bucketCount = Math.max(1, Math.min(MAX_BUCKETS, rawBuckets));
  const startMs = endMs - bucketCount * bucketMs;
  const filterAgentId = opts.agentId?.trim() || undefined;

  const counts = new Array<number>(bucketCount).fill(0);
  const errors = new Array<number>(bucketCount).fill(0);
  let requestsTotal = 0;
  let errorsTotal = 0;
  const perSession = new Map<string, SessionTrafficCounter>();

  // Query daemon-owned `logs.db` via `local.logs.query` so proxy traffic remains visible
  // after the Rust daemon drains and removes `spool-*.jsonl`. When daemon IPC is unavailable
  // (e.g. offline/test temp nexusHome), fall back to read-only local log journal/spool reads.
  // Pagination matches `logs_db.rs`'s `ORDER BY ts_ms ASC, id ASC` ordering: advance `sinceMs`
  // across distinct timestamps (with `seenIds` dedupe so backdated IDs are never double-counted
  // or skipped) and use a bounded `(sinceMs=T, untilMs=T, afterId)` tie-drain only when an entire
  // page shares one millisecond `T`.
  const logsDir = path.dirname(dbPath);
  const canFallbackLocal = fs.existsSync(dbPath) || fs.existsSync(logsDir);
  const PAGE_LIMIT = 2000;
  const MAX_PAGES = 25;
  const rows: Array<{
    ts_ms: number;
    event: string;
    agent: string | null;
    session_id: string | null;
  }> = [];
  const seenIds = new Set<number>();
  let useLocalFallback = false;

  const fetchLogsPage = async (pageQuery: LogQueryFilter): Promise<readonly ProxyActivityLogRecord[]> => {
    if (opts.queryLogs) {
      return opts.queryLogs(pageQuery);
    }
    if (!useLocalFallback) {
      const remote = await queryDaemonLogsPage(pageQuery, nexusHome);
      if (remote !== null) return remote;
      useLocalFallback = true;
    }
    return canFallbackLocal
      ? queryNexusLogs(pageQuery, { dbPath, nexusHome, drainSpools: false })
      : [];
  };

  const pushUniqueBatch = (batch: readonly ProxyActivityLogRecord[]): void => {
    for (const rec of batch) {
      if (typeof rec.id === "number" && Number.isFinite(rec.id)) {
        if (seenIds.has(rec.id)) continue;
        seenIds.add(rec.id);
      }
      rows.push({
        ts_ms: rec.ts_ms,
        event: rec.event,
        agent: rec.agent ?? null,
        session_id: rec.session_id ?? null,
      });
    }
  };

  try {
    let cursorTs = startMs;
    let pagesUsed = 0;
    while (pagesUsed < MAX_PAGES && cursorTs <= endMs) {
      const batch = await fetchLogsPage({
        events: ["delivery.proxy.input_seen", "delivery.proxy.error"],
        sinceMs: cursorTs,
        untilMs: endMs,
        ...(filterAgentId ? { agent: filterAgentId } : {}),
        ascending: true,
        limit: PAGE_LIMIT,
      });
      pagesUsed += 1;
      pushUniqueBatch(batch);
      if (batch.length < PAGE_LIMIT) break;

      const firstTs = Number(batch[0]?.ts_ms);
      const lastTs = Number(batch[batch.length - 1]?.ts_ms);
      if (!Number.isFinite(lastTs)) break;

      if (Number.isFinite(firstTs) && lastTs === firstTs) {
        // Entire page landed in a single millisecond: drain remaining ties at `lastTs` by `id ASC`
        // (since within one `ts_ms`, `ORDER BY ts_ms ASC, id ASC` is strictly ordered by `id ASC`).
        let tieAfterId = batch[batch.length - 1]?.id;
        while (pagesUsed < MAX_PAGES && typeof tieAfterId === "number") {
          const tieBatch = await fetchLogsPage({
            events: ["delivery.proxy.input_seen", "delivery.proxy.error"],
            sinceMs: lastTs,
            untilMs: lastTs,
            ...(filterAgentId ? { agent: filterAgentId } : {}),
            afterId: tieAfterId,
            ascending: true,
            limit: PAGE_LIMIT,
          });
          pagesUsed += 1;
          pushUniqueBatch(tieBatch);
          if (tieBatch.length < PAGE_LIMIT) break;
          const nextId = tieBatch[tieBatch.length - 1]?.id;
          if (typeof nextId !== "number" || nextId <= tieAfterId) break;
          tieAfterId = nextId;
        }
        cursorTs = lastTs + 1;
      } else {
        // Advance `sinceMs` to `lastTs` with NO `afterId`: any unseen ties at `lastTs` or later
        // timestamps with lower IDs remain visible, and already-seen rows at `lastTs` are deduped.
        cursorTs = lastTs;
      }
    }
    rows.sort((a, b) => a.ts_ms - b.ts_ms);

    for (const row of rows) {
      const ts = Number(row.ts_ms);
      if (!Number.isFinite(ts) || ts < startMs || ts > endMs) continue;
      const idx = Math.min(bucketCount - 1, Math.max(0, Math.floor((ts - startMs) / bucketMs)));
      const isInput = row.event === "delivery.proxy.input_seen";
      const isError = row.event === "delivery.proxy.error";
      if (isInput) {
        counts[idx] = (counts[idx] ?? 0) + 1;
        requestsTotal += 1;
      } else if (isError) {
        errors[idx] = (errors[idx] ?? 0) + 1;
        errorsTotal += 1;
      }
      const sid = typeof row.session_id === "string" ? row.session_id.trim() : "";
      if (sid) {
        const prev = perSession.get(sid) ?? {
          requests: 0,
          errors: 0,
          lastRequestMs: 0,
          agentId: null,
        };
        if (isInput) {
          prev.requests += 1;
          if (ts > prev.lastRequestMs) prev.lastRequestMs = ts;
        } else if (isError) {
          prev.errors += 1;
        }
        if (!prev.agentId && typeof row.agent === "string" && row.agent.trim()) {
          prev.agentId = row.agent.trim();
        }
        perSession.set(sid, prev);
      }
    }
  } catch {
    // Malformed or unreadable daemon logs degrade cleanly to zero observed counts.
  }

  const points: ProxyActivityPoint[] = [];
  for (let i = 0; i < bucketCount; i++) {
    points.push({
      start: new Date(startMs + i * bucketMs).toISOString(),
      count: counts[i]!,
      errors: errors[i]!,
    });
  }

  // Index live runtimes and member names so route rows carry current status & labels.
  const nameByAgentId = new Map<string, string>();
  const agentIdByMemberSession = new Map<string, string>();
  for (const member of opts.members ?? []) {
    if (member.remote) continue;
    const aid = member.agentId?.trim();
    const nm = member.name?.trim();
    const sid = member.sessionId?.trim();
    if (aid && nm) nameByAgentId.set(aid, nm);
    if (sid && aid) agentIdByMemberSession.set(sid, aid);
  }
  const runtimeById = new Map<string, ProxyLiveRuntimeLike>();
  const runtimeByAgentId = new Map<string, ProxyLiveRuntimeLike>();
  const isRuntimeActive = (rt: ProxyLiveRuntimeLike): boolean =>
    rt.active !== false && !rt.stoppedAt;
  for (const rt of opts.runtimes ?? []) {
    if (rt.remote) continue;
    const rid = rt.runtimeId?.trim();
    const sid = rt.sessionId?.trim();
    if (rid) runtimeById.set(rid, rt);
    if (sid) runtimeById.set(sid, rt);
    const aid = rt.agentId?.trim();
    const nm = rt.name?.trim();
    if (aid && nm && !nameByAgentId.has(aid)) nameByAgentId.set(aid, nm);
    if (aid) {
      const existing = runtimeByAgentId.get(aid);
      if (!existing || (!isRuntimeActive(existing) && isRuntimeActive(rt))) {
        runtimeByAgentId.set(aid, rt);
      }
    }
  }
  const matchLiveRuntime = (
    runtimeId: string | null,
    sessionId: string,
    agentId: string | null,
  ): ProxyLiveRuntimeLike | undefined => {
    if (runtimeId) {
      const byRid = runtimeById.get(runtimeId);
      if (byRid) return byRid;
    }
    const bySid = runtimeById.get(sessionId);
    if (bySid) return bySid;
    const resolvedAgentId = agentId ?? agentIdByMemberSession.get(sessionId) ?? null;
    return resolvedAgentId ? runtimeByAgentId.get(resolvedAgentId) : undefined;
  };

  const persistedRoutes = readPersistedProxyRoutes(nexusHome);
  const routeSummaries: ProxySessionRouteSummary[] = [];
  const seenSessions = new Set<string>();

  for (const route of persistedRoutes) {
    if (filterAgentId && route.agentId !== filterAgentId) continue;
    seenSessions.add(route.sessionId);
    const rt = matchLiveRuntime(route.runtimeId, route.sessionId, route.agentId);
    const stats = perSession.get(route.sessionId);
    const agentId =
      route.agentId ??
      rt?.agentId?.trim() ??
      stats?.agentId ??
      agentIdByMemberSession.get(route.sessionId) ??
      null;
    const agentName =
      (agentId ? nameByAgentId.get(agentId) : undefined) ?? rt?.name?.trim() ?? null;
    const active = rt ? isRuntimeActive(rt) : false;
    const startedAt =
      normalizeIsoTimestamp(rt?.startedAt) ??
      (route.mtimeMs > 0 ? new Date(route.mtimeMs).toISOString() : null);
    routeSummaries.push({
      sessionId: route.sessionId,
      agentId,
      agentName,
      harness: route.harness,
      accountRef: route.accountRef,
      active,
      witnessed: route.witnessed || (stats?.requests ?? 0) > 0,
      startedAt,
      lastRequestAt: stats && stats.lastRequestMs > 0 ? new Date(stats.lastRequestMs).toISOString() : null,
      requestCount: stats?.requests ?? 0,
      errorCount: stats?.errors ?? 0,
    });
  }

  // Also include sessions that emitted proxy telemetry in the window even if their route
  // file was later retired/cleaned up on stop.
  for (const [sessionId, stats] of perSession.entries()) {
    if (seenSessions.has(sessionId)) continue;
    const rt = matchLiveRuntime(null, sessionId, stats.agentId);
    const agentId =
      stats.agentId ??
      rt?.agentId?.trim() ??
      agentIdByMemberSession.get(sessionId) ??
      null;
    if (filterAgentId && agentId !== filterAgentId) continue;
    const agentName =
      (agentId ? nameByAgentId.get(agentId) : undefined) ?? rt?.name?.trim() ?? null;
    const active = rt ? isRuntimeActive(rt) : false;
    routeSummaries.push({
      sessionId,
      agentId,
      agentName,
      harness: rt?.harness?.trim() || "unknown",
      accountRef: null,
      active,
      witnessed: stats.requests > 0,
      startedAt: normalizeIsoTimestamp(rt?.startedAt),
      lastRequestAt: stats.lastRequestMs > 0 ? new Date(stats.lastRequestMs).toISOString() : null,
      requestCount: stats.requests,
      errorCount: stats.errors,
    });
  }

  routeSummaries.sort((a, b) => {
    if (a.active !== b.active) return a.active ? -1 : 1;
    if (b.requestCount !== a.requestCount) return b.requestCount - a.requestCount;
    return a.sessionId.localeCompare(b.sessionId);
  });

  const configInfo = inspectProxyConfig(nexusHome);
  const hasActiveOrObserved =
    requestsTotal > 0 || routeSummaries.some((r) => r.active || r.witnessed);
  const proxyStatus: ProxyRuntimeStatus = hasActiveOrObserved
    ? "active"
    : configInfo.configured
      ? "configured"
      : "not_configured";

  return {
    windowHours,
    bucket,
    start: new Date(startMs).toISOString(),
    end: new Date(endMs).toISOString(),
    proxyStatus,
    requestsTotal,
    errorsTotal,
    points,
    routes: routeSummaries,
  };
}
