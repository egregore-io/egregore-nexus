// Gateway conversation & operational-row compatibility store (T-1868 cutover).
//
// Durable credential & human-session retention operates exclusively on declared
// `gateway_credentials` and `gateway_human_session` tables using portable SQL.
// Legacy retired tables (`logs`, `rendered_conversations`, `rendered_messages`)
// are replaced by bounded in-memory compatibility rings (and structured logs via
// `emitGatewayLog`) so zero writes hit retired wholesale tables.
import type { Client } from "@libsql/client";

import { closeGatewayStore, getGatewayStore } from "../store/client";
import { gatewayStoreConfig, type GatewayStoreConfig } from "../store/config";
import { migrateGatewayStore } from "../store/migrations";

/** One persisted message row (its `content` is the JSON-encoded rendered turn). */
export interface StoredMessage {
  id: string;
  conversationId: string;
  /** Where it sits in the chat: the operator, the agent, or a system line. */
  role: "you" | "agent" | "system";
  /** Display author (operator name / agent name). */
  author: string;
  /** Opaque JSON the web renderer round-trips (a `PaneMessage`). */
  content: string;
  /** `streaming` while a turn is still arriving; `final` once settled. */
  status: "streaming" | "final";
  /** Epoch ms. */
  createdAt: number;
}

/** One operational log line compatibility record. */
export interface StoredLog {
  /** Monotonic row sequence. Present on reads, omit on writes. */
  seq?: number;
  /** Epoch ms. */
  ts: number;
  /** debug | info | warn | error. */
  level: string;
  /** A short scope tag (e.g. "composer", "observe", "persist", "run"). */
  scope: string;
  /** The conversation this line belongs to (when applicable). */
  conversationId?: string;
  /** Human-readable message. */
  message: string;
  /** Optional structured detail (JSON-encoded). */
  data?: string;
}

export interface WebconsoleRetentionSettings {
  /** Operational log retention window. Negative disables pruning. */
  retentionMs: number;
  /** Shared size threshold setting; continuous threshold-triggered sweeps are daemon-owned. */
  sizeThresholdMb: number;
  /** Test seam. Defaults to Date.now(). */
  now?: number;
}

export interface WebconsoleRetentionSweep {
  logs: number;
  restBearerTokens: number;
}

const MAX_IN_MEMORY_LOGS = 2_000;
const MAX_IN_MEMORY_CONVERSATIONS = 256;
const MAX_MESSAGES_PER_CONVERSATION = 500;

// Strictly monotonic process-wide sequence floor seeded from epoch microseconds
// (`Date.now() * 1000`, safe integer until year 2255) so reopening the store or
// restarting Gateway never resets log `seq` back to 1 and strands `LogDrawer`
// clients holding a pre-restart `afterSeq`.
let globalLogSeqFloor = Math.max(Date.now() * 1000, 1);

function allocateLogSeq(): number {
  const floor = Math.max(Date.now() * 1000, 1);
  globalLogSeqFloor = Math.max(globalLogSeqFloor + 1, floor);
  return globalLogSeqFloor;
}

interface VolatileConversationState {
  latestLogSeq: number;
  logs: Array<StoredLog & { seq: number }>;
  conversations: Map<string, { id: string; kind: string; title: string | null; updatedAt: number }>;
  messagesByConversation: Map<string, Map<string, StoredMessage>>;
}

const volatileStateByClient = new WeakMap<Client, VolatileConversationState>();

function volatileState(db: Client): VolatileConversationState {
  let state = volatileStateByClient.get(db);
  if (!state) {
    state = {
      latestLogSeq: globalLogSeqFloor,
      logs: [],
      conversations: new Map(),
      messagesByConversation: new Map(),
    };
    volatileStateByClient.set(db, state);
  }
  return state;
}

/** Compatibility name for the canonical, local-only Gateway store configuration. */
export function conversationDbConfig(env: NodeJS.ProcessEnv = process.env): GatewayStoreConfig {
  return gatewayStoreConfig(env);
}

/** Return the process-wide Gateway client and prune bounded operational residue. */
export async function createConversationStore(
  env: NodeJS.ProcessEnv = process.env,
): Promise<Client> {
  const client = await getGatewayStore(env);
  await pruneWebconsoleOperationalRows(client, webconsoleRetentionSettings(env));
  return client;
}

/** Compatibility migration entrypoint for tests and callers with an injected client. */
export async function initSchema(db: Client): Promise<void> {
  await migrateGatewayStore(db);
}

/** Append one operational log line to the bounded in-memory compatibility ring. */
export async function appendLog(db: Client, l: StoredLog): Promise<void> {
  await appendLogs(db, [l]);
}

/** Append one request's log lines in one bounded batch. */
export async function appendLogs(db: Client, logs: readonly StoredLog[]): Promise<void> {
  if (logs.length === 0) return;
  const state = volatileState(db);
  for (const l of logs) {
    const seq = allocateLogSeq();
    state.latestLogSeq = seq;
    state.logs.push({
      seq,
      ts: l.ts,
      level: l.level,
      scope: l.scope,
      ...(l.conversationId !== undefined ? { conversationId: l.conversationId } : {}),
      message: l.message,
      ...(l.data !== undefined ? { data: l.data } : {}),
    });
  }
  if (state.logs.length > MAX_IN_MEMORY_LOGS) {
    state.logs.splice(0, state.logs.length - MAX_IN_MEMORY_LOGS);
  }
}

/** Parse the shared retention env used by the daemon for operational tables. */
export function webconsoleRetentionSettings(
  env: NodeJS.ProcessEnv = process.env,
): WebconsoleRetentionSettings {
  return {
    retentionMs: parseIntegerEnv(env.NEXUS_COMMAND_INTENT_RETENTION_MS, 24 * 60 * 60 * 1000),
    sizeThresholdMb: parseIntegerEnv(env.NEXUS_REAP_SIZE_THRESHOLD_MB, 1024),
  };
}

/**
 * Prune expired/revoked credentials and orphaned human sessions on declared
 * `gateway_credentials` and `gateway_human_session` tables (portable SQL, zero `json_extract`)
 * plus expired in-memory compatibility logs.
 */
export async function pruneWebconsoleOperationalRows(
  db: Client,
  settings: WebconsoleRetentionSettings = webconsoleRetentionSettings(),
): Promise<WebconsoleRetentionSweep> {
  if (settings.retentionMs < 0) return { logs: 0, restBearerTokens: 0 };
  const nowMs = settings.now ?? Date.now();
  const cutoff = nowMs - settings.retentionMs;

  const state = volatileState(db);
  const beforeLogCount = state.logs.length;
  state.logs = state.logs.filter((entry) => entry.ts > cutoff);
  const prunedLogs = beforeLogCount - state.logs.length;

  let prunedBearerTokens = 0;
  try {
    // Portable SQLite + Postgres expiration check: read bearer rows and evaluate optional
    // `metadata_json.refresh_expires_at` in JS instead of SQLite-only `json_extract`.
    const bearerRows = await db.execute({
      sql: `SELECT credential_id, expires_at, revoked_at, metadata_json
            FROM gateway_credentials
            WHERE kind = 'bearer'`,
      args: [],
    });
    const expiredBearerIds: string[] = [];
    for (const row of bearerRows.rows) {
      const id = typeof row.credential_id === "string" ? row.credential_id : "";
      if (!id) continue;
      const revokedAt = row.revoked_at !== null && row.revoked_at !== undefined ? Number(row.revoked_at) : null;
      if (revokedAt !== null && Number.isFinite(revokedAt) && revokedAt <= cutoff) {
        expiredBearerIds.push(id);
        continue;
      }
      let effectiveExpiry: number | null =
        row.expires_at !== null && row.expires_at !== undefined ? Number(row.expires_at) : null;
      if (typeof row.metadata_json === "string" && row.metadata_json.length > 0) {
        try {
          const parsed = JSON.parse(row.metadata_json) as Record<string, unknown>;
          if (typeof parsed?.refresh_expires_at === "number" && Number.isFinite(parsed.refresh_expires_at)) {
            effectiveExpiry = parsed.refresh_expires_at;
          }
        } catch {
          // Fall back to expires_at when metadata_json is malformed.
        }
      }
      if (effectiveExpiry !== null && Number.isFinite(effectiveExpiry) && effectiveExpiry <= cutoff) {
        expiredBearerIds.push(id);
      }
    }
    if (expiredBearerIds.length > 0) {
      for (let i = 0; i < expiredBearerIds.length; i += 200) {
        const chunk = expiredBearerIds.slice(i, i + 200);
        const placeholders = chunk.map(() => "?").join(", ");
        const res = await db.execute({
          sql: `DELETE FROM gateway_credentials WHERE credential_id IN (${placeholders})`,
          args: chunk,
        });
        prunedBearerTokens += Number(res.rowsAffected ?? 0);
      }
    }

    await db.execute({
      sql: `DELETE FROM gateway_credentials
            WHERE kind = 'refresh'
              AND (expires_at <= ? OR (revoked_at IS NOT NULL AND revoked_at <= ?))`,
      args: [cutoff, cutoff],
    });
    await db.execute({
      sql: `DELETE FROM gateway_credentials
            WHERE kind = 'human'
              AND ((expires_at IS NOT NULL AND expires_at <= ?)
                   OR (revoked_at IS NOT NULL AND revoked_at <= ?))`,
      args: [cutoff, cutoff],
    });
    await db.execute({
      sql: `DELETE FROM gateway_human_session
            WHERE cookie_token NOT IN (SELECT credential_id FROM gateway_credentials WHERE kind = 'human')`,
      args: [],
    });
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    if (!/no such table/i.test(message)) throw error;
  }

  return {
    logs: prunedLogs,
    restBearerTokens: prunedBearerTokens,
  };
}

/** Current high-water log sequence for this store (monotonic across restarts). */
export function getLatestLogSeq(db: Client): number {
  const state = volatileState(db);
  return Math.max(state.latestLogSeq, globalLogSeqFloor);
}

/** Read recent compatibility logs (ascending by seq); `afterSeq` tails only newer lines. */
export async function getLogs(
  db: Client,
  opts: { limit?: number; afterSeq?: number; conversationId?: string } = {},
): Promise<StoredLog[]> {
  const { limit = 300, afterSeq = 0, conversationId } = opts;
  const state = volatileState(db);
  return state.logs
    .filter((entry) => entry.seq > afterSeq && (conversationId === undefined || entry.conversationId === conversationId))
    .slice(0, Math.max(0, limit))
    .map((entry) => ({ ...entry }));
}

function parseIntegerEnv(raw: string | undefined, fallback: number): number {
  if (raw == null || raw.trim() === "") return fallback;
  const parsed = Number.parseInt(raw, 10);
  return Number.isFinite(parsed) ? parsed : fallback;
}

/** Upsert a conversation header in the bounded in-memory compatibility cache. */
export async function upsertConversation(
  db: Client,
  args: { id: string; kind: string; title?: string; at: number },
): Promise<void> {
  const state = volatileState(db);
  const existing = state.conversations.get(args.id);
  if (existing) state.conversations.delete(args.id);
  state.conversations.set(args.id, {
    id: args.id,
    kind: args.kind,
    title: args.title ?? existing?.title ?? null,
    updatedAt: args.at,
  });
  while (state.conversations.size > MAX_IN_MEMORY_CONVERSATIONS) {
    const oldest = state.conversations.keys().next().value;
    if (oldest === undefined) break;
    state.conversations.delete(oldest);
    state.messagesByConversation.delete(oldest);
  }
}

/** Upsert a rendered message compatibility record in memory. */
export async function saveMessage(db: Client, m: StoredMessage): Promise<void> {
  await upsertConversation(db, {
    id: m.conversationId,
    kind: m.conversationId.startsWith("dm:") ? "dm" : "channel",
    at: m.createdAt,
  });
  const state = volatileState(db);
  let byId = state.messagesByConversation.get(m.conversationId);
  if (!byId) {
    byId = new Map();
    state.messagesByConversation.set(m.conversationId, byId);
  }
  const existing = byId.get(m.id);
  byId.set(m.id, existing ? { ...existing, content: m.content, status: m.status } : { ...m });
  if (byId.size > MAX_MESSAGES_PER_CONVERSATION) {
    const sorted = [...byId.values()].sort((a, b) => a.createdAt - b.createdAt);
    for (const stale of sorted.slice(0, byId.size - MAX_MESSAGES_PER_CONVERSATION)) {
      byId.delete(stale.id);
    }
  }
}

/** The shared Gateway store client. */
export function getConversationStore(): Promise<Client> {
  return createConversationStore();
}

/** Close the shared client during hot reload or controlled shutdown. */
export async function __resetConversationStore(): Promise<void> {
  await closeGatewayStore();
}

/** Purge a conversation's in-memory compatibility cache and logs. */
export async function deleteConversation(db: Client, conversationId: string): Promise<void> {
  const state = volatileState(db);
  state.conversations.delete(conversationId);
  state.messagesByConversation.delete(conversationId);
  state.logs = state.logs.filter((entry) => entry.conversationId !== conversationId);
}

/** Read the most recent compatibility messages in chronological display order. */
export async function getMessages(
  db: Client,
  conversationId: string,
  limit = 100,
): Promise<StoredMessage[]> {
  const state = volatileState(db);
  const byId = state.messagesByConversation.get(conversationId);
  if (!byId) return [];
  const all = [...byId.values()].sort((a, b) => a.createdAt - b.createdAt);
  const sliced = all.slice(Math.max(0, all.length - Math.max(0, limit)));
  return sliced.map((entry) => ({ ...entry }));
}
