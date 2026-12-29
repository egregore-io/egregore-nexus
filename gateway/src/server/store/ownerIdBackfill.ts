import type { Client } from "@libsql/client";
import type { GatewayPluginDbClient, PluginSqlStatement } from "./pluginDbClient";
import type { DaemonIpcCallOptions } from "../daemon/ipc";
import {
  canonicalOwnerIdentity,
  selectAuthoritativeOwnerRow,
  type AuthoritativeOwnerCandidate,
} from "../read/canonical";

export const OWNER_LABEL_TABLES = [
  "gateway_owner_devices",
  "gateway_peer_links",
  "gateway_peer_invites",
] as const;

export interface GatewayOwnerBackfillReport {
  backfilled: number;
  cleared: number;
}

/**
 * One-shot legacy cleanup for Gateway rows holding only `owner_name` with no `owner_agent_id`:
 * - rows whose `owner_name` matches this computer's durable owner receive `owner_agent_id`;
 * - rows with any other name have `owner_name` emptied (no name-based ownership fallback).
 */
export async function backfillGatewayOwnerAgentIds(
  db: Client,
  ownerAgentId: string,
  ownerName: string | null | undefined,
): Promise<GatewayOwnerBackfillReport> {
  const id = ownerAgentId.trim();
  if (!id) throw new Error("ownerAgentId must not be empty");
  const name = ownerName?.trim() || null;

  let backfilled = 0;
  let cleared = 0;
  for (const table of OWNER_LABEL_TABLES) {
    if (name) {
      const assigned = await db.execute({
        sql: `UPDATE ${table}
              SET owner_agent_id = ?
              WHERE owner_agent_id IS NULL AND owner_name = ?`,
        args: [id, name],
      });
      backfilled += Number(assigned.rowsAffected ?? 0);
    }
    const emptied = await db.execute({
      sql: `UPDATE ${table}
            SET owner_name = NULL
            WHERE owner_agent_id IS NULL AND owner_name IS NOT NULL`,
      args: [],
    });
    cleared += Number(emptied.rowsAffected ?? 0);
  }
  return { backfilled, cleared };
}

export const OWNER_AGENT_ID_BACKFILL_MARKER = "owner_agent_id_backfill_done";

export interface LocalOwnerIdentity {
  agentId: string;
  name: string | null;
}

/**
 * Resolve the local durable human owner (`h_*`) using the same authoritative owner selection as
 * core (`canonicalOwnerIdentity`). Never falls back to lexicographically first `h_*`.
 */
export async function resolveLocalOwnerFromDirectory(
  db: Client,
): Promise<LocalOwnerIdentity | null> {
  try {
    const owner = await canonicalOwnerIdentity(db);
    if (!owner?.agentId) return null;
    const name = owner.name?.trim() || null;
    return { agentId: owner.agentId, name };
  } catch {
    return null;
  }
}

export async function resolveLocalOwnerAgentId(db: Client): Promise<string | null> {
  return (await resolveLocalOwnerFromDirectory(db))?.agentId ?? null;
}

/**
 * Same one-shot legacy cleanup executed over the daemon's `plugin.db.batch` IPC surface during
 * Gateway's `onEnable` / `onUpgrade` migration hook, AFTER legacy import completes.
 *
 * Only stamps `OWNER_AGENT_ID_BACKFILL_MARKER` in `gateway_id_sequences` when a durable owner
 * row is actually read from `identities_directory_v1` and the backfill succeeds. Missing owner,
 * missing view, or read errors leave the marker unstamped so the next boot retries cleanly.
 */
export async function backfillGatewayOwnerAgentIdsViaPluginDb(
  pluginDb: GatewayPluginDbClient,
  ownerAgentId: string,
  ownerName: string | null | undefined,
  opts?: DaemonIpcCallOptions,
): Promise<void> {
  const id = ownerAgentId.trim();
  if (!id) throw new Error("ownerAgentId must not be empty");
  const name = ownerName?.trim() || null;

  const statements: PluginSqlStatement[] = [];
  for (const table of OWNER_LABEL_TABLES) {
    if (name) {
      statements.push({
        sql: `UPDATE ${table}
              SET owner_agent_id = ?
              WHERE owner_agent_id IS NULL AND owner_name = ?`,
        params: [id, name],
      });
    }
    statements.push({
      sql: `UPDATE ${table}
            SET owner_name = NULL
            WHERE owner_agent_id IS NULL AND owner_name IS NOT NULL`,
      params: [],
    });
  }
  statements.push({
    sql: `INSERT INTO gateway_id_sequences (name, next_id)
          VALUES (?, ?)
          ON CONFLICT(name) DO NOTHING`,
    params: [OWNER_AGENT_ID_BACKFILL_MARKER, Date.now()],
  });
  await pluginDb.batch(statements, "migration", opts);
}

/**
 * Check `OWNER_AGENT_ID_BACKFILL_MARKER`, read the durable owner from `identities_directory_v1`
 * (using only declared columns), and run the one-shot backfill when an owner is present.
 * Returns `true` only when the backfill ran and stamped the marker.
 */
export async function backfillGatewayOwnerAgentIdsIfPending(
  pluginDb: GatewayPluginDbClient,
  opts?: DaemonIpcCallOptions,
): Promise<boolean> {
  const markerCheck = await pluginDb.queryObjects<{ next_id: number }>(
    "SELECT next_id FROM gateway_id_sequences WHERE name = ? LIMIT 1",
    [OWNER_AGENT_ID_BACKFILL_MARKER],
    opts,
  );
  if (markerCheck.rows.length > 0) return false;

  let ownerRows: AuthoritativeOwnerCandidate[];
  try {
    ownerRows = (
      await pluginDb.queryObjects<AuthoritativeOwnerCandidate>(
        `SELECT d.agent_id, d.name, d.tier, d.status, m.metadata_json
         FROM identities_directory_v1 d
         LEFT JOIN identities_metadata_v1 m ON m.agent_id = d.agent_id
         WHERE d.agent_id LIKE 'h_%'
         ORDER BY d.updated_at DESC, d.agent_id ASC`,
        [],
        opts,
      )
    ).rows;
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    if (!/no such column:\s*(?:[a-z_][a-z0-9_]*\.)?status\b/i.test(msg)) {
      return false;
    }
    ownerRows = (
      await pluginDb
        .queryObjects<AuthoritativeOwnerCandidate>(
          `SELECT d.agent_id, d.name, d.tier, m.metadata_json
           FROM identities_directory_v1 d
           LEFT JOIN identities_metadata_v1 m ON m.agent_id = d.agent_id
           WHERE d.agent_id LIKE 'h_%'
           ORDER BY d.updated_at DESC, d.agent_id ASC`,
          [],
          opts,
        )
        .catch(() => ({ rows: [] as AuthoritativeOwnerCandidate[] }))
    ).rows;
  }
  const owner = selectAuthoritativeOwnerRow(ownerRows);
  const agentId = owner?.agent_id ? String(owner.agent_id).trim() : "";
  if (!agentId) return false;
  const ownerName = owner?.name !== null && owner?.name !== undefined ? String(owner.name).trim() || null : null;

  await backfillGatewayOwnerAgentIdsViaPluginDb(pluginDb, agentId, ownerName, opts);
  return true;
}

export const OWNER_NAME_UPDATED_AT_PREFIX = "owner_name_updated_at:";

export function ownerNameUpdatedAtKey(deviceId: string): string {
  return `${OWNER_NAME_UPDATED_AT_PREFIX}${deviceId.trim()}`;
}

/**
 * Refresh the local owner's display label `owner_name` across local devices and peer invites keyed
 * strictly by the owner's stable `owner_agent_id`, and advance each updated device's durable
 * `owner_name_updated_at:<device_id>` marker in `gateway_id_sequences` in one atomic write batch
 * so stale snapshots from offline peers cannot overwrite newer labels.
 *
 * `gateway_peer_links.owner_name` stores the *remote* peer's owner name (updated from peer
 * handshake/owner frames), so a local rename must never overwrite it.
 */
export async function updateGatewayOwnerDisplayName(
  db: Client,
  ownerAgentId: string,
  newName: string,
  updatedAtMs?: number,
): Promise<number> {
  const id = ownerAgentId.trim();
  const label = newName.trim();
  if (!id) throw new Error("ownerAgentId must not be empty");
  if (!label) throw new Error("newName must not be empty");

  const versionTs = Math.trunc(
    typeof updatedAtMs === "number" && Number.isFinite(updatedAtMs) && updatedAtMs > 0
      ? updatedAtMs
      : Date.now(),
  );
  const results = await db.batch(
    [
      {
        sql: `UPDATE gateway_owner_devices
              SET owner_name = ?
              WHERE owner_agent_id = ?`,
        args: [label, id],
      },
      {
        sql: `UPDATE gateway_peer_invites
              SET owner_name = ?
              WHERE owner_agent_id = ?`,
        args: [label, id],
      },
      {
        sql: `INSERT INTO gateway_id_sequences (name, next_id)
              SELECT ? || device_id, ?
              FROM gateway_owner_devices
              WHERE owner_agent_id = ?
              ON CONFLICT(name) DO UPDATE SET
                next_id = MAX(gateway_id_sequences.next_id + 1, excluded.next_id)`,
        args: [OWNER_NAME_UPDATED_AT_PREFIX, versionTs, id],
      },
    ],
    "write",
  );

  return Number(results[0]?.rowsAffected ?? 0) + Number(results[1]?.rowsAffected ?? 0);
}
