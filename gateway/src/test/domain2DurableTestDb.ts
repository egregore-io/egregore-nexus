/**
 * Test-only schema bootstrapper for T-1868 Domain 2 (`devices`, `identity`, `accounts`, `acp`, `mcp`).
 *
 * Applies the 43 declared portable `gateway_*` durable tables via `applyGatewayDurableTestSchema`
 * (zero edits to production `store/migrations.ts`, zero SQLite triggers) and wires declared
 * `identities_*_v1` / `core_shared_*_v1` read views for isolated `:memory:` tests.
 */
import type { Client } from "@libsql/client";

import { applyGatewayDurableTestSchema as applyBaseGatewayDurableTestSchema } from "@server/store/tests/durableTestSchema";

async function tableOrViewExists(db: Client, name: string): Promise<boolean> {
  const res = await db.execute({
    sql: "SELECT 1 FROM sqlite_master WHERE type IN ('table', 'view') AND name = ? LIMIT 1",
    args: [name],
  });
  return res.rows.length > 0;
}

export async function applyGatewayDurableTestSchema(db: Client): Promise<void> {
  await applyBaseGatewayDurableTestSchema(db);

  // If legacy `agent_metadata` and `identities` exist in the fixture DB, back `identities_metadata_v1`
  // with `agent_metadata` preferring explicit metadata rows while falling back to `identities.metadata_json`.
  if ((await tableOrViewExists(db, "agent_metadata")) && (await tableOrViewExists(db, "identities"))) {
    await db.execute("DROP VIEW IF EXISTS identities_metadata_v1");
    await db.execute(`
      CREATE VIEW identities_metadata_v1 AS
      SELECT
        i.agent_id AS agent_id,
        COALESCE(m.metadata_json, i.metadata_json) AS metadata_json,
        COALESCE(m.revision, 1) AS revision,
        COALESCE(m.updated_at, i.updated_at) AS updated_at
      FROM identities i
      LEFT JOIN agent_metadata m ON m.agent_id = i.agent_id
      UNION ALL
      SELECT m.agent_id, m.metadata_json, m.revision, m.updated_at
      FROM agent_metadata m
      WHERE NOT EXISTS (SELECT 1 FROM identities i WHERE i.agent_id = m.agent_id)
    `);
  } else if (await tableOrViewExists(db, "agent_metadata")) {
    await db.execute("DROP VIEW IF EXISTS identities_metadata_v1");
    await db.execute(`
      CREATE VIEW identities_metadata_v1 AS
      SELECT agent_id, metadata_json, revision, updated_at
      FROM agent_metadata
    `);
  }

  // Note: `gateway_mcp_acl`, `gateway_mcp_acl_audit`, `gateway_mcp_access_denials`, and
  // `gateway_id_sequences` are applied directly from production `GATEWAY_DURABLE_SCHEMA_STATEMENTS`
  // + `GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS` via `applyGatewayDurableTestSchema(db)`.
}
