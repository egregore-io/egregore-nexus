import type { Client } from "@libsql/client";

import { Kind } from "@shared/types";
import { parseEntityKind } from "@server/identity/entityKind";
import {
  callDaemonQuery,
  type DaemonIpcCallOptions,
  type DaemonIpcCaller,
} from "../daemon/ipc";
import { formatErrorForLog } from "../store/storageErrors";
import { purgeIdentityProjectionRows } from "./apply";

const EXPORT_PAGE_LIMIT = 500;
const MAX_EXPORT_PAGES = 1_000;
const DEFAULT_EXPORT_TIMEOUT_MS = 5_000;

const LOCAL_OPERATOR_CALLER: DaemonIpcCaller = {
  name: "Nexus Gateway",
  project: "default",
  sessionId: "local-operator",
  runtimeId: "local-operator",
  kind: "human",
  tier: "admin",
};

export interface ReconcileDurableAgentsOptions {
  now?: () => number;
  shouldAbort?: () => boolean;
}

export interface ReconcileDurableAgentsResult {
  status: "ok" | "failed" | "aborted";
  droppedAgentIds: string[];
}

/**
 * Fetch the authoritative set of durable agent IDs from the daemon's persistent identity store.
 * Fails closed (throws) on IPC errors or malformed/incomplete export payloads so callers never
 * reconcile against partial data.
 */
export async function fetchDaemonDurableAgentIds(
  options: DaemonIpcCallOptions = {},
): Promise<Set<string>> {
  const agentIds = new Set<string>();
  const seenCursors = new Set<string>();
  let cursor: string | undefined;

  for (let page = 0; page < MAX_EXPORT_PAGES; page += 1) {
    options.signal?.throwIfAborted();
    const raw = await callDaemonQuery<unknown>(
      "local.store.export",
      {
        kind: "identities",
        ...(cursor ? { cursor } : {}),
        limit: EXPORT_PAGE_LIMIT,
      },
      LOCAL_OPERATOR_CALLER,
      { timeoutMs: DEFAULT_EXPORT_TIMEOUT_MS, ...options },
    );
    const parsed = parseIdentitiesExportPage(raw);
    for (const agentId of parsed.agentIds) {
      agentIds.add(agentId);
    }
    if (parsed.nextCursor === undefined) {
      return agentIds;
    }
    if (seenCursors.has(parsed.nextCursor)) {
      throw new Error("daemon identities export returned a repeating cursor");
    }
    seenCursors.add(parsed.nextCursor);
    cursor = parsed.nextCursor;
  }

  throw new Error(`daemon identities export exceeded ${MAX_EXPORT_PAGES} pages`);
}

/**
 * Reconcile Gateway-projected `identities` against the daemon's authoritative durable agent IDs.
 *
 * Fail-closed: if fetching or validating the daemon snapshot fails, drops zero rows.
 * Human/non-agent identities and rows updated at or after `queryStartedAt` are always preserved.
 */
export async function reconcileDurableAgents(
  db: Client,
  fetchDurableAgentIds: () => Promise<Iterable<string>>,
  options: ReconcileDurableAgentsOptions = {},
): Promise<ReconcileDurableAgentsResult> {
  const now = options.now ?? Date.now;
  const queryStartedAt = now();

  let liveAgentIds: Set<string>;
  try {
    const rawIds = await fetchDurableAgentIds();
    liveAgentIds = validateDurableAgentIdSet(rawIds);
  } catch (error) {
    logReconcileFailure("fetch", error);
    return { status: "failed", droppedAgentIds: [] };
  }

  if (options.shouldAbort?.()) {
    return { status: "aborted", droppedAgentIds: [] };
  }

  try {
    const tx = await db.transaction("write");
    try {
      if (options.shouldAbort?.()) {
        return { status: "aborted", droppedAgentIds: [] };
      }
      const result = await tx.execute(
        "SELECT agent_id, role, metadata_json, updated_at FROM identities",
      );
      const droppedAgentIds: string[] = [];
      for (const row of result.rows) {
        const agentId = typeof row.agent_id === "string" ? row.agent_id : String(row.agent_id ?? "");
        if (!agentId || liveAgentIds.has(agentId)) continue;
        if (!isAgentIdentityRow(agentId, row.role, row.metadata_json)) continue;
        const updatedAt = Number(row.updated_at);
        if (!Number.isFinite(updatedAt) || updatedAt >= queryStartedAt) continue;
        droppedAgentIds.push(agentId);
      }
      // An outage can leave metadata behind without an identity row. It cannot be found by
      // the identity sweep above, but the same complete durable snapshot remains authoritative.
      const orphanedMetadata = await tx.execute(
        `SELECT m.agent_id, m.updated_at FROM agent_metadata m
         LEFT JOIN identities i ON i.agent_id = m.agent_id
         WHERE i.agent_id IS NULL`,
      );
      for (const row of orphanedMetadata.rows) {
        const agentId = String(row.agent_id ?? "");
        if (!agentId || agentId === "local-operator" || liveAgentIds.has(agentId)) continue;
        const updatedAt = Number(row.updated_at);
        if (!Number.isFinite(updatedAt) || updatedAt >= queryStartedAt) continue;
        droppedAgentIds.push(agentId);
      }
      if (droppedAgentIds.length === 0) {
        return { status: "ok", droppedAgentIds: [] };
      }
      for (const agentId of droppedAgentIds) {
        await purgeIdentityProjectionRows(tx, agentId);
      }
      await tx.commit();
      return { status: "ok", droppedAgentIds };
    } finally {
      if (!tx.closed) await tx.rollback();
    }
  } catch (error) {
    logReconcileFailure("apply", error);
    return { status: "failed", droppedAgentIds: [] };
  }
}

export function isAgentIdentityRow(
  agentId: string,
  role: unknown,
  metadataJson: unknown,
): boolean {
  if (agentId === "local-operator") return false;
  const metadata = parseMetadataObject(metadataJson);
  if (typeof metadata.kind === "string" && metadata.kind.trim().length > 0) {
    try {
      return parseEntityKind(metadata.kind.trim()).kind === Kind.Agent;
    } catch {
      return false;
    }
  }
  if (typeof role === "string" && role.trim().length > 0) {
    try {
      return parseEntityKind(role.trim()).kind === Kind.Agent;
    } catch {
      // Display roles such as "lead" or "default" are not non-agent kinds.
    }
  }
  return true;
}

function parseIdentitiesExportPage(raw: unknown): {
  agentIds: string[];
  nextCursor?: string;
} {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
    throw new Error("daemon identities export payload must be an object");
  }
  const record = raw as Record<string, unknown>;
  if (record.kind !== "identities") {
    throw new Error(`unexpected daemon export kind: ${String(record.kind)}`);
  }
  if (record.authority !== "identity") {
    throw new Error(
      `daemon identities export lacks identity authority: ${String(record.authority)}`,
    );
  }
  if (!Array.isArray(record.rows)) {
    throw new Error("daemon identities export payload is missing rows array");
  }
  const agentIds: string[] = [];
  for (const entry of record.rows) {
    if (!entry || typeof entry !== "object" || Array.isArray(entry)) {
      throw new Error("daemon identities export row must be an object");
    }
    const agentId = (entry as Record<string, unknown>).agent_id;
    if (typeof agentId !== "string" || agentId.trim().length === 0) {
      throw new Error("daemon identities export row is missing agent_id");
    }
    agentIds.push(agentId);
  }
  const nextCursorRaw = record.nextCursor;
  if (nextCursorRaw === null || nextCursorRaw === undefined) {
    return { agentIds };
  }
  if (typeof nextCursorRaw !== "string" || nextCursorRaw.trim().length === 0) {
    throw new Error("daemon identities export returned invalid nextCursor");
  }
  return { agentIds, nextCursor: nextCursorRaw };
}

function validateDurableAgentIdSet(rawIds: unknown): Set<string> {
  if (
    rawIds === null
    || rawIds === undefined
    || typeof rawIds === "string"
    || typeof (rawIds as Iterable<unknown>)[Symbol.iterator] !== "function"
  ) {
    throw new Error("durable agent id snapshot must be an iterable of agent IDs");
  }
  const ids = new Set<string>();
  for (const entry of rawIds as Iterable<unknown>) {
    if (typeof entry !== "string" || entry.trim().length === 0) {
      throw new Error("durable agent id snapshot contains an invalid agent ID");
    }
    ids.add(entry);
  }
  return ids;
}

function parseMetadataObject(raw: unknown): Record<string, unknown> {
  if (raw && typeof raw === "object" && !Array.isArray(raw)) {
    return raw as Record<string, unknown>;
  }
  if (typeof raw !== "string") return {};
  try {
    const parsed = JSON.parse(raw) as unknown;
    return parsed && typeof parsed === "object" && !Array.isArray(parsed)
      ? (parsed as Record<string, unknown>)
      : {};
  } catch {
    return {};
  }
}

function logReconcileFailure(operation: string, error: unknown): void {
  const diagnostic = formatErrorForLog(error, {
    component: "projection",
    operation: `reconcileMembers.${operation}`,
    fallbackClass: "projection_error",
  });
  process.stderr.write(
    `[gateway:projection] member reconciliation skipped (fail-closed): ${diagnostic}\n`,
  );
}
