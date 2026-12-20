import type { Client } from "@libsql/client";
import { scanLocalMessagesPages } from "../read/canonical";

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
      sql: `SELECT d.agent_id, d.tier, m.metadata_json
            FROM identities_directory_v1 d
            LEFT JOIN identities_metadata_v1 m ON m.agent_id = d.agent_id
            WHERE (d.agent_id = ? OR lower(d.name) = lower(?))
            LIMIT 1`,
      args: [clean, clean],
    });
    const row = res.rows[0];
    if (!row) return null;
    const aid = typeof row.agent_id === "string" ? row.agent_id.trim() : "";
    if (!aid || aid.startsWith("h_")) return null;
    if (typeof row.metadata_json === "string") {
      try {
        const parsed = JSON.parse(row.metadata_json) as Record<string, unknown>;
        const role = typeof parsed.role === "string" ? parsed.role.trim().toLowerCase() : "";
        const kind = typeof parsed.kind === "string" ? parsed.kind.trim().toLowerCase() : "";
        if (role === "human" || kind === "human") return null;
      } catch {
        // Ignore malformed metadata JSON.
      }
    }
    const tier = typeof row.tier === "string" ? row.tier.trim().toLowerCase() : "";
    if (tier === "human") return null;
    return aid;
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

  const seenMessageIds = new Set<string>();
  const addTimestamp = (messageId: string, rawTs: number) => {
    if (!Number.isFinite(rawTs) || seenMessageIds.has(messageId)) return;
    seenMessageIds.add(messageId);
    const ts = rawTs > 0 && rawTs < 10_000_000_000 ? rawTs * 1000 : rawTs;
    if (ts < fromMs || ts > endMs) return;
    const idx = Math.min(buckets - 1, Math.max(0, Math.floor((ts - fromMs) / bucketMs)));
    counts[idx] = (counts[idx] ?? 0) + 1;
  };

  const msgRes = await store.execute({
    sql: `SELECT message_id, created_at
          FROM core_shared_thread_messages_v1
          WHERE from_agent_id = ?
            AND created_at >= ?
            AND created_at <= ?`,
    args: [opts.agentId, fromMs, endMs],
  });

  for (const row of msgRes.rows) {
    addTimestamp(String(row.message_id), Number(row.created_at));
  }

  // Merge sent DM/topic messages from authoritative daemon IPC `local.messages.page`
  // via keyset pagination (never capping at 500 rows before filtering) because
  // `core_shared_thread_messages_v1` stores thread messages only.
  const localMessages = await scanLocalMessagesPages(
    store,
    { participant: opts.agentId },
    {
      minCreatedAt: fromMs,
      ignoreErrors: true,
      filter: (msg) => msg.fromAgentId === opts.agentId,
    },
  );
  for (const msg of localMessages) {
    addTimestamp(msg.messageId, Number(msg.createdAt));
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
