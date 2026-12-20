/**
 * T-1868 Path A: Portable Gateway durable schema bootstrap (`gateway_*` tables in `nexus.db`).
 *
 * Replaces legacy v1–v13 unprefixed `gateway.db` DDL with the declared portable `gateway_*`
 * schema (`durableSchema.ts` + `durableExtendedSchema.ts`). All Core & Identities tables are
 * owned by their respective authorities and read strictly through declared `*_v1` shared views.
 */
import { randomUUID } from "node:crypto";
import type { Client, InStatement } from "@libsql/client";

import { GATEWAY_DURABLE_SCHEMA_STATEMENTS } from "./durableSchema";
import { GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS } from "./durableExtendedSchema";
import type { GatewayPluginDbClient } from "./pluginDbClient";

export const CURRENT_GATEWAY_SCHEMA_VERSION = 13;
export const CURRENT_GATEWAY_SCHEMA_NAME = "im_messaging_core_v1";

export interface GatewaySchemaDowngradeResult {
  fromVersion: number;
  toVersion: number;
  droppedTables: string[];
  droppedIndexes: string[];
  retainedLaneBindings: number;
}

/**
 * Idempotently apply all declared portable `gateway_*` durable tables and indexes, seed the
 * singleton `gateway_durable_queue_meta` row, and record `CURRENT_GATEWAY_SCHEMA_VERSION` in
 * `gateway_schema_migrations`.
 */
export async function migrateGatewayStore(db: Client): Promise<void> {
  const now = Date.now();
  const stmts: InStatement[] = [
    ...GATEWAY_DURABLE_SCHEMA_STATEMENTS,
    ...GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS,
    {
      sql: `INSERT INTO gateway_durable_queue_meta (id, durable_epoch, durable_floor_seq, updated_at)
            VALUES (1, ?, 0, ?)
            ON CONFLICT(id) DO NOTHING`,
      args: [`gw_${randomUUID()}`, now],
    },
    {
      sql: `INSERT INTO gateway_schema_migrations (version, name, applied_at)
            VALUES (?, ?, ?)
            ON CONFLICT(version) DO NOTHING`,
      args: [CURRENT_GATEWAY_SCHEMA_VERSION, CURRENT_GATEWAY_SCHEMA_NAME, now],
    },
  ];
  if (typeof db.batch === "function") {
    await db.batch(stmts, "write");
  } else {
    for (const stmt of stmts) {
      await db.execute(stmt);
    }
  }
}

/**
 * Apply all declared portable `gateway_*` durable DDL and seed rows over the daemon's
 * `plugin.db.batch` IPC surface (`mode: "migration"` for DDL, `mode: "normal"` for DML).
 */
export async function migrateGatewayPluginDb(pluginDb: GatewayPluginDbClient): Promise<void> {
  const ddlSteps = [
    ...GATEWAY_DURABLE_SCHEMA_STATEMENTS,
    ...GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS,
  ].map((sql) => ({ sql }));
  await pluginDb.batch(ddlSteps, "migration");
  const now = Date.now();
  await pluginDb.batch(
    [
      {
        sql: `INSERT INTO gateway_durable_queue_meta (id, durable_epoch, durable_floor_seq, updated_at)
              VALUES (1, ?, 0, ?)
              ON CONFLICT(id) DO NOTHING`,
        params: [`gw_${randomUUID()}`, now],
      },
      {
        sql: `INSERT INTO gateway_schema_migrations (version, name, applied_at)
              VALUES (?, ?, ?)
              ON CONFLICT(version) DO NOTHING`,
        params: [CURRENT_GATEWAY_SCHEMA_VERSION, CURRENT_GATEWAY_SCHEMA_NAME, now],
      },
    ],
    "normal",
  );
}

/**
 * Legacy v13 -> v12 downgrade hook retained for export compatibility. Post-T-1868 cutover
 * rollback is driven by `scripts/t1868/migrate_rehearsal.py` + `parity_gate.py`.
 */
export async function downgradeGatewayStoreSchema(
  _db: Client,
): Promise<GatewaySchemaDowngradeResult> {
  return {
    fromVersion: CURRENT_GATEWAY_SCHEMA_VERSION,
    toVersion: 12,
    droppedTables: [],
    droppedIndexes: [],
    retainedLaneBindings: 0,
  };
}

/**
 * Legacy `projection_events` retention index hook retained as a no-op because the wholesale
 * `projection_events` ledger is retired in T-1868.
 */
export async function ensureProjectionEventsRetentionIndex(_db: Client): Promise<void> {
  // No-op: wholesale `projection_events` table retired under T-1868.
}

/** Test-only helper kept for export compatibility; bootstraps the current durable schema. */
export async function createInitialGatewayStoreForTest(db: Client): Promise<void> {
  await migrateGatewayStore(db);
}
