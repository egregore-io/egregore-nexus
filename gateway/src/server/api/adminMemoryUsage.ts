import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";

export type MemoryAgentState = "running" | "idle" | "stopped";
export type RestartTrigger = "automatic" | "manual";
export type RestartReason = "user" | "update" | "memory_limit" | "crash" | "scheduled";

export interface MemoryHistoryPoint {
  at: string;
  bytes: number;
}

export interface MachineMemoryUsage {
  currentBytes: number;
  peakBytes: number;
  limitBytes: number | null;
  history: MemoryHistoryPoint[];
}

export interface AgentMemoryUsageRow {
  agentId: string;
  name: string;
  state: MemoryAgentState;
  currentBytes: number | null;
  peakBytes: number | null;
  limitBytes: number | null;
}

export interface AgentRestartRecord {
  agentId: string;
  at: string;
  trigger: RestartTrigger;
  reason: RestartReason;
  actor: string | null;
}

export interface AdminMemoryUsageResponse {
  machine: MachineMemoryUsage;
  agents: AgentMemoryUsageRow[];
  restarts: AgentRestartRecord[];
}

export interface AgentMemoryProfileLike {
  mode?: string | null;
  memoryMax?: string | null;
}

export interface AgentMemorySettingsLike {
  defaults?: { memoryMax?: string | null } | null;
  global?: { enabled?: boolean; memoryMax?: string | null } | null;
  harnesses?: Record<string, AgentMemoryProfileLike | undefined> | null;
  agents?: Record<string, AgentMemoryProfileLike | undefined> | null;
}

export interface MemoryRosterEntry {
  agentId: string;
  name: string;
  harness?: string | null;
  state: MemoryAgentState;
  currentBytes?: number | null;
}

const FIVE_MIN_MS = 5 * 60_000;
const MAX_HISTORY_POINTS = 288;
const SEVEN_DAYS_MS = 7 * 24 * 60 * 60_000;
const MAX_RESTARTS_PER_AGENT = 20;

const UNIT_MULTIPLIERS: Record<string, number> = {
  "": 1,
  b: 1,
  k: 1024,
  kb: 1024,
  kib: 1024,
  m: 1024 ** 2,
  mb: 1024 ** 2,
  mib: 1024 ** 2,
  g: 1024 ** 3,
  gb: 1024 ** 3,
  gib: 1024 ** 3,
  t: 1024 ** 4,
  tb: 1024 ** 4,
  tib: 1024 ** 4,
};

/** Parse systemd/Nexus memory size strings (e.g. "3G", "1500MiB", "512M") into integer bytes. */
export function parseMemorySpecToBytes(spec: string | null | undefined): number | null {
  if (typeof spec !== "string") return null;
  const clean = spec.trim().toLowerCase();
  if (!clean || clean === "none" || clean === "infinity" || clean === "unlimited") return null;
  const match = /^(\d+(?:\.\d+)?)\s*([a-z]*)$/.exec(clean);
  if (!match) return null;
  const num = Number(match[1]);
  const unit = match[2] ?? "";
  const mult = UNIT_MULTIPLIERS[unit];
  if (!Number.isFinite(num) || num <= 0 || mult === undefined) return null;
  return Math.round(num * mult);
}

/** Resolve effective `memoryMax` limit in bytes following agent -> harness -> global -> defaults. */
export function resolveEffectiveAgentLimitBytes(
  settings: AgentMemorySettingsLike | null | undefined,
  agentId: string,
  harness?: string | null,
): number | null {
  if (!settings) return null;
  const agentOv = settings.agents?.[agentId];
  if (agentOv?.mode === "none") return null;
  if (agentOv?.memoryMax) {
    const parsed = parseMemorySpecToBytes(agentOv.memoryMax);
    if (parsed !== null) return parsed;
  }
  const harnessKey = harness?.trim().toLowerCase();
  const harnessOv = harnessKey ? settings.harnesses?.[harnessKey] : undefined;
  if (harnessOv?.mode === "none") return null;
  if (harnessOv?.memoryMax) {
    const parsed = parseMemorySpecToBytes(harnessOv.memoryMax);
    if (parsed !== null) return parsed;
  }
  if (settings.global?.enabled === false) return null;
  if (settings.global?.memoryMax) {
    const parsed = parseMemorySpecToBytes(settings.global.memoryMax);
    if (parsed !== null) return parsed;
  }
  if (settings.defaults?.memoryMax) {
    return parseMemorySpecToBytes(settings.defaults.memoryMax);
  }
  return null;
}

/** Best-effort Linux `/proc/<pid>/status` VmRSS reader (bytes). Returns null if unavailable. */
export function readPidRssBytes(pid: number): number | null {
  if (!Number.isInteger(pid) || pid <= 0) return null;
  try {
    const text = readFileSync(`/proc/${pid}/status`, "utf8");
    const match = /^VmRSS:\s+(\d+)\s+kB$/m.exec(text);
    if (!match) return null;
    const kb = Number(match[1]);
    return Number.isFinite(kb) && kb >= 0 ? kb * 1024 : null;
  } catch {
    return null;
  }
}

const NEXUS_AGENT_SCOPE_RE = /^nexus-(?:acp|mux|pty|codex)-([A-Za-z0-9_]+)-\d+-\d+\.scope$/;

/**
 * Best-effort Linux cgroup v2 `memory.current` reader for live managed Nexus agent scopes
 * (`nexus-acp-*`, `nexus-mux-*`, `nexus-pty-*`, `nexus-codex-*`).
 * Returns a map of `agentId -> bytes`. Degrades to `{}` on non-Linux or when cgroupfs is absent.
 */
export function readLiveCgroupAgentMemoryBytes(options?: {
  cgroupDir?: string | null;
  sessionToAgentId?: ReadonlyMap<string, string>;
}): Record<string, number> {
  const uid = typeof process.getuid === "function" ? process.getuid() : null;
  const dir =
    options?.cgroupDir !== undefined
      ? options.cgroupDir
      : uid !== null
        ? `/sys/fs/cgroup/user.slice/user-${uid}.slice/user@${uid}.service/app.slice`
        : null;
  if (!dir) return {};

  let entries: string[];
  try {
    entries = readdirSync(dir);
  } catch {
    return {};
  }

  const totals: Record<string, number> = {};
  for (const entry of entries) {
    const match = NEXUS_AGENT_SCOPE_RE.exec(entry);
    if (!match) continue;
    const rawId = match[1];
    if (!rawId) continue;
    try {
      const raw = readFileSync(join(dir, entry, "memory.current"), "utf8").trim();
      const bytes = Number(raw);
      if (!Number.isFinite(bytes) || bytes < 0) continue;
      const agentId =
        options?.sessionToAgentId?.get(rawId) ??
        (rawId.startsWith("a_") ? rawId : rawId.startsWith("s_") ? `a_${rawId}` : rawId);
      totals[agentId] = (totals[agentId] ?? 0) + Math.round(bytes);
    } catch {
      // Scope exited between readdir and readFile, or memory.current unreadable.
    }
  }
  return totals;
}

function localMidnightMs(nowMs: number): number {
  const d = new Date(nowMs);
  d.setHours(0, 0, 0, 0);
  return d.getTime();
}

interface StoredRestart {
  agentId: string;
  atMs: number;
  trigger: RestartTrigger;
  reason: RestartReason;
  actor: string | null;
}

export class AdminMemoryTracker {
  private dayStartMs = 0;
  private machinePeakBytes = 0;
  private readonly agentPeakBytes = new Map<string, number>();
  private readonly historyByBucket = new Map<number, number>();
  private readonly restartsByAgent = new Map<string, StoredRestart[]>();

  private rolloverIfNeeded(nowMs: number): number {
    const midnight = localMidnightMs(nowMs);
    if (this.dayStartMs !== midnight) {
      this.dayStartMs = midnight;
      this.machinePeakBytes = 0;
      this.agentPeakBytes.clear();
      this.historyByBucket.clear();
    }
    return midnight;
  }

  recordSample(nowMs: number, agentBytesById: ReadonlyMap<string, number>): void {
    const midnight = this.rolloverIfNeeded(nowMs);
    let total = 0;
    let sawAny = false;
    for (const [agentId, bytes] of agentBytesById.entries()) {
      if (!Number.isFinite(bytes) || bytes < 0) continue;
      sawAny = true;
      const rounded = Math.round(bytes);
      total += rounded;
      const prev = this.agentPeakBytes.get(agentId) ?? 0;
      if (rounded > prev) this.agentPeakBytes.set(agentId, rounded);
    }
    if (!sawAny) return;
    if (total > this.machinePeakBytes) this.machinePeakBytes = total;
    const bucketStart = Math.max(midnight, Math.floor(nowMs / FIVE_MIN_MS) * FIVE_MIN_MS);
    this.historyByBucket.set(bucketStart, total);
    if (this.historyByBucket.size > MAX_HISTORY_POINTS) {
      const sortedKeys = [...this.historyByBucket.keys()].sort((a, b) => a - b);
      while (sortedKeys.length > MAX_HISTORY_POINTS) {
        const oldest = sortedKeys.shift();
        if (oldest !== undefined) this.historyByBucket.delete(oldest);
      }
    }
  }

  recordRestart(entry: {
    agentId: string;
    atMs: number;
    trigger: RestartTrigger;
    reason: RestartReason;
    actor: string | null;
  }): void {
    const aid = entry.agentId.trim();
    if (!aid) return;
    const cutoff = entry.atMs - SEVEN_DAYS_MS;
    const list = (this.restartsByAgent.get(aid) ?? []).filter((r) => r.atMs >= cutoff);
    list.unshift({
      agentId: aid,
      atMs: entry.atMs,
      trigger: entry.trigger,
      reason: entry.reason,
      actor: entry.actor?.trim() || null,
    });
    list.sort((a, b) => b.atMs - a.atMs);
    this.restartsByAgent.set(aid, list.slice(0, MAX_RESTARTS_PER_AGENT));
  }

  snapshot(opts: {
    nowMs: number;
    windowHours?: number;
    agentId?: string;
    roster: readonly MemoryRosterEntry[];
    settings?: AgentMemorySettingsLike | null;
  }): AdminMemoryUsageResponse {
    const midnight = this.rolloverIfNeeded(opts.nowMs);
    const windowHours = Math.max(1, Math.min(24, Math.trunc(opts.windowHours ?? 24)));
    const historyFloor = Math.max(midnight, opts.nowMs - windowHours * 60 * 60_000);

    // Record any fresh readings attached to roster entries.
    const liveReadings = new Map<string, number>();
    for (const r of opts.roster) {
      if (typeof r.currentBytes === "number" && Number.isFinite(r.currentBytes) && r.currentBytes >= 0) {
        liveReadings.set(r.agentId, Math.round(r.currentBytes));
      }
    }
    if (liveReadings.size > 0) {
      this.recordSample(opts.nowMs, liveReadings);
    }

    let machineCurrent = 0;
    let totalLimits = 0;
    let hasAnyLimit = false;
    const allAgents: AgentMemoryUsageRow[] = [];

    for (const r of opts.roster) {
      const currentBytes = liveReadings.has(r.agentId) ? liveReadings.get(r.agentId)! : null;
      if (currentBytes !== null) machineCurrent += currentBytes;
      const peak = this.agentPeakBytes.get(r.agentId);
      const peakBytes = peak !== undefined ? peak : currentBytes;
      const limitBytes = resolveEffectiveAgentLimitBytes(opts.settings, r.agentId, r.harness);
      if (limitBytes !== null) {
        totalLimits += limitBytes;
        hasAnyLimit = true;
      }
      allAgents.push({
        agentId: r.agentId,
        name: r.name,
        state: r.state,
        currentBytes,
        peakBytes,
        limitBytes,
      });
    }

    const filterAgentId = opts.agentId?.trim() || undefined;
    const agents = filterAgentId
      ? allAgents.filter((a) => a.agentId === filterAgentId)
      : allAgents;
    agents.sort((a, b) => a.name.localeCompare(b.name) || a.agentId.localeCompare(b.agentId));

    const history: MemoryHistoryPoint[] = [...this.historyByBucket.entries()]
      .filter(([ts]) => ts >= historyFloor && ts <= opts.nowMs)
      .sort((a, b) => a[0] - b[0])
      .slice(-MAX_HISTORY_POINTS)
      .map(([ts, bytes]) => ({ at: new Date(ts).toISOString(), bytes }));

    const restartCutoff = opts.nowMs - SEVEN_DAYS_MS;
    const restarts: AgentRestartRecord[] = [];
    for (const [aid, list] of this.restartsByAgent.entries()) {
      if (filterAgentId && aid !== filterAgentId) continue;
      for (const r of list) {
        if (r.atMs < restartCutoff) continue;
        restarts.push({
          agentId: r.agentId,
          at: new Date(r.atMs).toISOString(),
          trigger: r.trigger,
          reason: r.reason,
          actor: r.actor,
        });
      }
    }
    restarts.sort((a, b) => b.at.localeCompare(a.at));

    return {
      machine: {
        currentBytes: machineCurrent,
        peakBytes: Math.max(this.machinePeakBytes, machineCurrent),
        limitBytes: hasAnyLimit ? totalLimits : null,
        history,
      },
      agents,
      restarts,
    };
  }
}

export const defaultAdminMemoryTracker = new AdminMemoryTracker();
