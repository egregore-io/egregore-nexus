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
import {
  backfillLegacyGatewayIngressCallerPrincipalIfPresent,
  importLegacyGatewayStoreIfPresent,
  type LegacyGatewayImportResult,
  type LegacyIngressCallerPrincipalBackfillResult,
} from "./legacyImport";
import { backfillGatewayOwnerAgentIdsIfPending } from "./ownerIdBackfill";
import type { GatewayPluginDbClient } from "./pluginDbClient";
import type { DaemonIpcCallOptions } from "../daemon/ipc";

export const CURRENT_GATEWAY_SCHEMA_VERSION = 15;
export const CURRENT_GATEWAY_SCHEMA_NAME = "gateway_owner_agent_id";

export interface ExpectedGatewayTableSchema {
  table: `gateway_${string}`;
  columns: readonly string[];
}

interface AdditiveGatewayColumnMigration {
  table: `gateway_${string}`;
  column: string;
  definition: string;
}

const ADDITIVE_GATEWAY_COLUMN_MIGRATIONS: readonly AdditiveGatewayColumnMigration[] = Object.freeze([
  {
    table: "gateway_ingress",
    column: "caller_principal_id",
    definition: "TEXT",
  },
  {
    table: "gateway_remote_access_policy",
    column: "chosen_at",
    definition: "BIGINT",
  },
  {
    table: "gateway_owner_devices",
    column: "owner_agent_id",
    definition: "TEXT",
  },
  {
    table: "gateway_peer_links",
    column: "owner_agent_id",
    definition: "TEXT",
  },
  {
    table: "gateway_peer_invites",
    column: "owner_agent_id",
    definition: "TEXT",
  },
]);

const TABLE_CONSTRAINT_PREFIXES = new Set([
  "PRIMARY",
  "UNIQUE",
  "CHECK",
  "FOREIGN",
  "CONSTRAINT",
]);

/**
 * Extracts every declared `gateway_*` table and its expected columns directly from the portable
 * DDL statements (`durableSchema.ts` + `durableExtendedSchema.ts`). Used by both post-migration
 * verification and normal Gateway boot readiness checks so schema drift fails loudly before any
 * runtime write can fail with `SQLITE_ERROR: no such column`.
 */
export function parseExpectedGatewaySchemaTables(): readonly ExpectedGatewayTableSchema[] {
  const allStatements = [
    ...GATEWAY_DURABLE_SCHEMA_STATEMENTS,
    ...GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS,
  ];
  const tables: ExpectedGatewayTableSchema[] = [];
  for (const rawSql of allStatements) {
    const headerMatch = /^\s*CREATE\s+TABLE\s+IF\s+NOT\s+EXISTS\s+(gateway_[a-z0-9_]+)\s*\(([\s\S]+)\)\s*$/i.exec(
      rawSql.trim(),
    );
    if (!headerMatch) continue;
    const table = headerMatch[1]! as `gateway_${string}`;
    const body = headerMatch[2]!;
    const columns: string[] = [];
    // Split top-level column/constraint entries, respecting nested parentheses, SQL single-quoted
    // string literals (e.g. DEFAULT '{"mode":"all","agentIds":[]}'), and `--` line comments.
    const parts: string[] = [];
    let depth = 0;
    let inSingleQuote = false;
    let inLineComment = false;
    let start = 0;
    for (let i = 0; i < body.length; i += 1) {
      const ch = body[i]!;
      if (inLineComment) {
        if (ch === "\n") inLineComment = false;
        continue;
      }
      if (inSingleQuote) {
        if (ch === "'") {
          if (body[i + 1] === "'") {
            i += 1;
          } else {
            inSingleQuote = false;
          }
        }
        continue;
      }
      if (ch === "-" && body[i + 1] === "-") {
        inLineComment = true;
        i += 1;
        continue;
      }
      if (ch === "'") {
        inSingleQuote = true;
        continue;
      }
      if (ch === "(") depth += 1;
      else if (ch === ")") depth = Math.max(0, depth - 1);
      else if (ch === "," && depth === 0) {
        parts.push(body.slice(start, i));
        start = i + 1;
      }
    }
    parts.push(body.slice(start));

    for (const part of parts) {
      const cleaned = part.replace(/--[^\n]*/g, "").trim();
      if (!cleaned) continue;
      const firstToken = /^"?([a-z_][a-z0-9_]*)"?\b/i.exec(cleaned)?.[1];
      if (!firstToken) continue;
      if (TABLE_CONSTRAINT_PREFIXES.has(firstToken.toUpperCase())) continue;
      columns.push(firstToken);
    }
    if (columns.length > 0) {
      tables.push({ table, columns });
    }
  }
  return tables;
}

function isMissingColumnError(err: unknown): boolean {
  const msg = err instanceof Error ? err.message : String(err);
  return /no such column/i.test(msg);
}

/**
 * Verifies every declared `gateway_*` table and column exists in `nexus.db` using pure authorized
 * `SELECT <cols> FROM <table> WHERE 0 = 1` probes (zero B-tree reads, 100% permitted by the
 * plugin_db SQL authorizer). Fails loudly with the exact missing table/column list.
 */
export async function verifyGatewayPluginDbSchemaColumns(
  pluginDb: GatewayPluginDbClient,
  opts?: DaemonIpcCallOptions,
): Promise<{ tablesVerified: number; columnsVerified: number }> {
  const expected = parseExpectedGatewaySchemaTables();
  const failures: string[] = [];
  let columnsVerified = 0;
  for (const entry of expected) {
    // Table-qualify every column (`g."col"`) so SQLite DQS_DML=1 (rusqlite default) can NEVER
    // silently reinterpret a missing double-quoted column name as a string literal!
    const colList = entry.columns.map((c) => `g."${c}"`).join(", ");
    try {
      await pluginDb.query(`SELECT ${colList} FROM ${entry.table} AS g WHERE 0 = 1`, [], opts);
      columnsVerified += entry.columns.length;
    } catch (err) {
      const detail = err instanceof Error ? err.message : String(err);
      failures.push(`${entry.table}: ${detail}`);
    }
  }
  if (failures.length > 0) {
    throw new Error(
      `Gateway plugin.db schema parity check failed (${failures.length} table(s)): ${failures.join("; ")}`,
    );
  }
  return { tablesVerified: expected.length, columnsVerified };
}

async function applyAdditiveGatewayColumnMigrations(
  pluginDb: GatewayPluginDbClient,
  opts?: DaemonIpcCallOptions,
): Promise<void> {
  const alterSteps: Array<{ sql: string }> = [];
  for (const mig of ADDITIVE_GATEWAY_COLUMN_MIGRATIONS) {
    try {
      // Table-qualified `g."col"` prevents SQLite DQS_DML=1 string-literal fallback on missing columns.
      await pluginDb.query(`SELECT g."${mig.column}" FROM ${mig.table} AS g WHERE 0 = 1`, [], opts);
    } catch (err) {
      if (!isMissingColumnError(err)) throw err;
      alterSteps.push({
        sql: `ALTER TABLE ${mig.table} ADD COLUMN "${mig.column}" ${mig.definition}`,
      });
    }
  }
  if (alterSteps.length > 0) {
    await pluginDb.batch(alterSteps, "migration", opts);
  }
}

async function applyAdditiveGatewayColumnMigrationsToClient(db: Client): Promise<void> {
  for (const mig of ADDITIVE_GATEWAY_COLUMN_MIGRATIONS) {
    try {
      await db.execute(`SELECT g."${mig.column}" FROM ${mig.table} AS g WHERE 0 = 1`);
    } catch (err) {
      if (!isMissingColumnError(err)) throw err;
      await db.execute(`ALTER TABLE ${mig.table} ADD COLUMN "${mig.column}" ${mig.definition}`);
    }
  }
}

export interface GatewaySchemaDowngradeResult {
  fromVersion: number;
  toVersion: number;
  droppedTables: string[];
  droppedIndexes: string[];
  retainedLaneBindings: number;
}

/**
 * Idempotently apply all declared portable `gateway_*` durable tables and indexes, additive
 * column upgrades, seed the singleton `gateway_durable_queue_meta` row, and record
 * `CURRENT_GATEWAY_SCHEMA_VERSION` in `gateway_schema_migrations`.
 */
export async function migrateGatewayStore(db: Client): Promise<void> {
  const now = Date.now();
  const stmts: InStatement[] = [
    ...GATEWAY_DURABLE_SCHEMA_STATEMENTS,
    ...GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS,
  ];
  if (typeof db.batch === "function") {
    await db.batch(stmts, "write");
  } else {
    for (const stmt of stmts) {
      await db.execute(stmt);
    }
  }
  await applyAdditiveGatewayColumnMigrationsToClient(db);
  const seedStmts: InStatement[] = [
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
    await db.batch(seedStmts, "write");
  } else {
    for (const stmt of seedStmts) {
      await db.execute(stmt);
    }
  }
}

/**
 * Apply all declared portable `gateway_*` durable DDL, additive column upgrades, strict schema
 * column verification, and seed rows over the daemon's `plugin.db.batch` IPC surface.
 *
 * Must only be invoked inside Gateway's `onEnable` / `onUpgrade` lifecycle hook where the daemon
 * unlocks `PluginBatchMode::Migration`.
 */
export async function migrateGatewayPluginDb(
  pluginDb: GatewayPluginDbClient,
  opts?: DaemonIpcCallOptions,
): Promise<void> {
  const ddlSteps = [
    ...GATEWAY_DURABLE_SCHEMA_STATEMENTS,
    ...GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS,
  ].map((sql) => ({ sql }));
  await pluginDb.batch(ddlSteps, "migration", opts);
  await applyAdditiveGatewayColumnMigrations(pluginDb, opts);
  await verifyGatewayPluginDbSchemaColumns(pluginDb, opts);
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
    "migration",
    opts,
  );
}

/**
 * Read-only schema readiness verification for normal runtime Gateway boot over `plugin.db.*` IPC.
 * Verifies both `gateway_schema_migrations >= CURRENT_GATEWAY_SCHEMA_VERSION` AND every declared
 * `gateway_*` table/column before allowing the Gateway to serve. Never requests `mode: "migration"`.
 */
export async function verifyGatewayPluginDbSchemaReady(
  pluginDb: GatewayPluginDbClient,
  opts?: DaemonIpcCallOptions,
): Promise<{ schemaVersion: number; name: string }> {
  const res = await pluginDb.queryObjects<{ version: number; name: string }>(
    "SELECT version, name FROM gateway_schema_migrations WHERE version >= ? ORDER BY version DESC LIMIT 1",
    [CURRENT_GATEWAY_SCHEMA_VERSION],
    opts,
  );
  const row = res.rows[0];
  if (!row || Number(row.version) < CURRENT_GATEWAY_SCHEMA_VERSION) {
    throw new Error(
      `Gateway plugin.db schema is not initialized (expected version >= ${CURRENT_GATEWAY_SCHEMA_VERSION}); wait for daemon plugin onEnable/onUpgrade migration to complete`,
    );
  }
  await verifyGatewayPluginDbSchemaColumns(pluginDb, opts);
  return {
    schemaVersion: Number(row.version),
    name: String(row.name ?? CURRENT_GATEWAY_SCHEMA_NAME),
  };
}

export interface GatewayPluginLifecycleMigrationResult {
  schemaVersion: number;
  legacyImport: LegacyGatewayImportResult;
  ingressCallerPrincipalBackfill: LegacyIngressCallerPrincipalBackfillResult;
  ownerAgentIdBackfilled: boolean;
}

/**
 * Full Gateway `onEnable` / `onUpgrade` lifecycle migration hook:
 * 1. Idempotently applies all portable `gateway_*` DDL + additive `ALTER TABLE` upgrades
 *    (`mode: "migration"`), verifies every expected `gateway_*` table/column loudly, and stamps
 *    `CURRENT_GATEWAY_SCHEMA_VERSION`.
 * 2. Idempotently imports any legacy `.70` and `.71`-window shadow Gateway data via read-only
 *    `plugin.legacy.export_gateway_store` (guarded by one-time `keep` marker).
 * 3. Idempotently backfills `gateway_ingress.caller_principal_id` from legacy `gateway.db` on
 *    upgraded `8.3.71.1` stores where `legacy_gateway_db_import_v1` was already stamped.
 */
export async function runGatewayPluginLifecycleMigration(
  pluginDb: GatewayPluginDbClient,
  opts?: DaemonIpcCallOptions,
): Promise<GatewayPluginLifecycleMigrationResult> {
  await migrateGatewayPluginDb(pluginDb, opts);
  const legacyImport = await importLegacyGatewayStoreIfPresent(pluginDb, opts);
  const ingressCallerPrincipalBackfill =
    await backfillLegacyGatewayIngressCallerPrincipalIfPresent(pluginDb, opts);
  const ownerAgentIdBackfilled = await backfillGatewayOwnerAgentIdsIfPending(pluginDb, opts);
  return {
    schemaVersion: CURRENT_GATEWAY_SCHEMA_VERSION,
    legacyImport,
    ingressCallerPrincipalBackfill,
    ownerAgentIdBackfilled,
  };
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
