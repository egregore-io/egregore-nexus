/**
 * Cached presence state for the optional `identities` plugin (`identities.carrier` /
 * `identities_directory_v1`).
 *
 * Rules:
 * - Identities plugin installed and active -> identity lookups use `identities_directory_v1`
 *   and ONLY it (never silently falling back to `runtime_id`).
 * - Identities plugin absent/disabled -> Core-only path (`core_shared_runtime_status_v1` +
 *   `core_shared_sessions_v1` / `runtime_id`) is the normal path.
 *
 * Presence is populated once at Gateway startup (`plugin.db.capability_token` / `plugin.db.tables`)
 * and updated on live `plugin.changed` push events or operator plugin enable/disable/remove —
 * NEVER probed per request.
 */

import type { Client } from "@libsql/client";

const PROJECTION_RAW_CLIENT_SYMBOL = Symbol.for("nexus.gateway.projectionRawClient");

function unwrapClient(db: Client): Client {
  let cur: unknown = db;
  const seen = new Set<unknown>();
  while (cur && typeof cur === "object" && !seen.has(cur)) {
    seen.add(cur);
    const wrapped = (cur as Record<PropertyKey, unknown>)[PROJECTION_RAW_CLIENT_SYMBOL];
    if (!wrapped || typeof wrapped !== "object") break;
    cur = wrapped;
  }
  return cur as Client;
}

const presenceByClient = new WeakMap<Client, boolean>();
const inFlightProbeByClient = new WeakMap<Client, Promise<boolean>>();

/** Explicitly set the cached `identities` plugin active state for `db`. */
export function setIdentitiesPluginActive(db: Client, active: boolean): void {
  const key = unwrapClient(db);
  presenceByClient.set(key, active);
}

/** Synchronously read the cached `identities` plugin state if already initialized. */
export function getCachedIdentitiesPluginActive(db: Client): boolean | undefined {
  return presenceByClient.get(unwrapClient(db));
}

/**
 * Return whether the `identities` plugin is active for `db`.
 *
 * Fast O(1) cache hit after Gateway startup (`setIdentitiesPluginActive`). For standalone
 * in-memory test DBs that were not initialized through `getGatewayStore()`, performs a single
 * one-time `sqlite_master` check for `identities_directory_v1` and caches the boolean.
 */
export async function isIdentitiesPluginActive(db: Client): Promise<boolean> {
  const key = unwrapClient(db);
  const cached = presenceByClient.get(key);
  if (cached !== undefined) return cached;

  let probe = inFlightProbeByClient.get(key);
  if (!probe) {
    probe = (async (): Promise<boolean> => {
      try {
        const res = await db.execute(
          "SELECT 1 FROM sqlite_master WHERE name = 'identities_directory_v1' LIMIT 1",
        );
        const active = res.rows.length > 0;
        presenceByClient.set(key, active);
        return active;
      } catch {
        // If `sqlite_master` is unavailable (e.g. plugin-db authorizer on a minimal harness
        // that didn't seed presence), assume the plugin is active so we fail closed rather
        // than silently masking a missing directory row.
        presenceByClient.set(key, true);
        return true;
      } finally {
        inFlightProbeByClient.delete(key);
      }
    })();
    inFlightProbeByClient.set(key, probe);
  }
  return probe;
}
