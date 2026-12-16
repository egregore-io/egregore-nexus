import type { Client } from "@libsql/client";

export type ActivityBucketSize = "5m" | "1h" | "4h";

const BUCKET_MS_BY_SIZE: Record<ActivityBucketSize, number> = {
  "5m": 5 * 60_000,
  "1h": 60 * 60_000,
  "4h": 4 * 60 * 60_000,
};

export interface ActivityHistoryPoint {
  start: string;
  count: number;
}

export interface AgentActivityHistoryResponse {
  agentId: string;
  bucket: ActivityBucketSize;
  end: string;
  points: ActivityHistoryPoint[];
}

export interface SingleAgentActivityOptions {
  agentId: string;
  bucket?: ActivityBucketSize;
  buckets?: number;
  nowMs?: number;
}

const DEFAULT_BUCKETS = 42;
const MIN_BUCKETS = 1;
const MAX_BUCKETS = 168;

export function parseActivityBucketSize(raw: string | undefined): ActivityBucketSize | null {
  if (!raw || !raw.trim()) return "1h";
  const normalized = raw.trim().toLowerCase();
  if (normalized === "5m" || normalized === "1h" || normalized === "4h") {
    return normalized;
  }
  return null;
}

function clampInt(value: number | undefined, fallback: number, min: number, max: number): number {
  if (typeof value !== "number" || !Number.isFinite(value)) return fallback;
  return Math.max(min, Math.min(max, Math.trunc(value)));
}

/**
 * Resolve a durable agent identity (by `agent_id` or `name`) from Gateway's
 * canonical `identities` table. Returns `null` if unknown or non-agent.
 */
export async function resolveCanonicalAgentId(
  store: Client,
  idOrName: string,
): Promise<string | null> {
  const clean = idOrName.trim();
  if (!clean) return null;
  try {
    const res = await store.execute({
      sql: `SELECT agent_id, role FROM identities
            WHERE (agent_id = ? OR lower(name) = lower(?))
            LIMIT 1`,
      args: [clean, clean],
    });
    const row = res.rows[0];
    if (!row) return null;
    const role = typeof row.role === "string" ? row.role.trim().toLowerCase() : "";
    if (role === "human") return null;
    const aid = typeof row.agent_id === "string" ? row.agent_id.trim() : "";
    return aid || null;
  } catch {
    return null;
  }
}

/**
 * Compute bucketed per-agent work activity history for sparklines (T-1525)
 * from Gateway's durable `bus_messages` table.
 *
 * Counts ONLY the agent's own work events (`from_agent_id = agentId`),
 * never messages it received. Returns `buckets` oldest-first points.
 */
export async function querySingleAgentActivityHistory(
  store: Client,
  opts: SingleAgentActivityOptions,
): Promise<AgentActivityHistoryResponse> {
  const bucket: ActivityBucketSize = opts.bucket ?? "1h";
  const bucketMs = BUCKET_MS_BY_SIZE[bucket];
  const buckets = clampInt(opts.buckets, DEFAULT_BUCKETS, MIN_BUCKETS, MAX_BUCKETS);
  const endMs =
    typeof opts.nowMs === "number" && Number.isFinite(opts.nowMs)
      ? Math.trunc(opts.nowMs)
      : Date.now();
  const fromMs = endMs - bucketMs * buckets;

  const counts = new Array<number>(buckets).fill(0);

  const msgRes = await store.execute({
    sql: `SELECT created_at
          FROM bus_messages
          WHERE from_agent_id = ?
            AND created_at >= ?
            AND created_at <= ?`,
    args: [opts.agentId, fromMs, endMs],
  });

  for (const row of msgRes.rows) {
    const rawTs = Number(row.created_at);
    if (!Number.isFinite(rawTs)) continue;
    const ts = rawTs > 0 && rawTs < 10_000_000_000 ? rawTs * 1000 : rawTs;
    if (ts < fromMs || ts > endMs) continue;
    const idx = Math.min(buckets - 1, Math.max(0, Math.floor((ts - fromMs) / bucketMs)));
    counts[idx] = (counts[idx] ?? 0) + 1;
  }

  const points: ActivityHistoryPoint[] = [];
  for (let i = 0; i < buckets; i++) {
    points.push({
      start: new Date(fromMs + i * bucketMs).toISOString(),
      count: counts[i]!,
    });
  }

  return {
    agentId: opts.agentId,
    bucket,
    end: new Date(endMs).toISOString(),
    points,
  };
}
