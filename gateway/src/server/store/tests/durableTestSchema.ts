/**
 * Test-only schema bootstrapper for T-1868 Path A domain cutover tests.
 *
 * Applies all 43 declared portable `gateway_*` durable tables (`durableSchema.ts` +
 * `durableExtendedSchema.ts`) and creates read-only `*_v1` shared-view stubs backed by
 * whatever seed tables exist in the in-memory test DB (or standalone tables when running
 * without legacy `migrateGatewayStore`).
 */
import type { Client } from "@libsql/client";

import { GATEWAY_DURABLE_SCHEMA_STATEMENTS } from "../durableSchema";
import { GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS } from "../durableExtendedSchema";

async function tableExists(db: Client, name: string): Promise<boolean> {
  const res = await db.execute({
    sql: "SELECT 1 FROM sqlite_master WHERE type IN ('table', 'view') AND name = ? LIMIT 1",
    args: [name],
  });
  return res.rows.length > 0;
}

export async function applyGatewayDurableTestSchema(db: Client): Promise<void> {
  const ddl = [
    ...GATEWAY_DURABLE_SCHEMA_STATEMENTS,
    ...GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS,
  ];
  if (typeof db.batch === "function") {
    await db.batch(ddl, "write");
  } else {
    for (const sql of ddl) {
      await db.execute(sql);
    }
  }

  // Declared core_shared_*_v1 & identities_*_v1 read-only view stubs for isolated `:memory:` tests.
  if (await tableExists(db, "bus_messages")) {
    await db.execute(`
      CREATE VIEW IF NOT EXISTS core_shared_thread_messages_v1 AS
      SELECT
        message_id, kind, from_name, from_agent_id, to_name, to_agent_id,
        thread_id, topic, summary, body, provenance_json, created_at,
        metadata_json, NULL AS mention_json, NULL AS project
      FROM bus_messages
    `);
  } else {
    await db.execute(`
      CREATE TABLE IF NOT EXISTS core_shared_thread_messages_v1 (
        message_id TEXT PRIMARY KEY, kind TEXT, from_name TEXT, from_agent_id TEXT,
        to_name TEXT, to_agent_id TEXT, thread_id TEXT, topic TEXT,
        summary TEXT, body TEXT, provenance_json TEXT, created_at BIGINT,
        metadata_json TEXT, mention_json TEXT, project TEXT
      )
    `);
  }

  if (await tableExists(db, "threads")) {
    await db.execute(`
      CREATE VIEW IF NOT EXISTS core_shared_threads_v1 AS
      SELECT thread_id, name, NULL AS project, archived_at, created_at, updated_at
      FROM threads
    `);
  } else {
    await db.execute(`
      CREATE TABLE IF NOT EXISTS core_shared_threads_v1 (
        thread_id TEXT PRIMARY KEY, name TEXT, project TEXT,
        archived_at BIGINT, created_at BIGINT, updated_at BIGINT
      )
    `);
  }

  if (await tableExists(db, "delivery_outcomes")) {
    await db.execute(`
      CREATE VIEW IF NOT EXISTS core_shared_delivery_v1 AS
      SELECT
        message_id,
        recipient_agent_id,
        NULL AS recipient_runtime_id,
        state,
        CASE
          WHEN last_event_id LIKE 'delivery:%:%:%' THEN
            CAST(substr(
              substr(last_event_id, instr(last_event_id, ':') + 1),
              instr(substr(last_event_id, instr(last_event_id, ':') + 1), ':') + 1,
              instr(
                substr(
                  substr(last_event_id, instr(last_event_id, ':') + 1),
                  instr(substr(last_event_id, instr(last_event_id, ':') + 1), ':') + 1
                ),
                ':'
              ) - 1
            ) AS INTEGER)
          WHEN error_json LIKE '%"target_dead"%' OR error_json LIKE '%"target_unreachable"%' THEN 0
          ELSE -1
        END AS attempt,
        settled_at AS created_at,
        settled_at AS updated_at
      FROM delivery_outcomes
    `);
    await db.execute(`
      CREATE VIEW IF NOT EXISTS core_shared_delivery_receipts_v1 AS
      SELECT
        message_id, recipient_agent_id, settled_at AS delivered_at,
        state AS stage, settled_at
      FROM delivery_outcomes
    `);
  } else {
    await db.execute(`
      CREATE TABLE IF NOT EXISTS core_shared_delivery_v1 (
        message_id TEXT, recipient_agent_id TEXT, recipient_runtime_id TEXT,
        state TEXT, attempt BIGINT, created_at BIGINT, updated_at BIGINT
      )
    `);
    await db.execute(`
      CREATE TABLE IF NOT EXISTS core_shared_delivery_receipts_v1 (
        message_id TEXT, recipient_agent_id TEXT, delivered_at BIGINT,
        stage TEXT, settled_at BIGINT
      )
    `);
  }

  if (await tableExists(db, "identities")) {
    await db.execute(`
      CREATE VIEW IF NOT EXISTS identities_directory_v1 AS
      SELECT agent_id, name, tier, 'online' AS status, NULL AS active_session_id, updated_at
      FROM identities
    `);
    await db.execute(`
      CREATE VIEW IF NOT EXISTS identities_metadata_v1 AS
      SELECT agent_id, metadata_json, 1 AS revision, updated_at
      FROM identities
    `);
  } else {
    await db.execute(`
      CREATE TABLE IF NOT EXISTS identities_directory_v1 (
        agent_id TEXT PRIMARY KEY, name TEXT, tier TEXT, status TEXT,
        active_session_id TEXT, updated_at BIGINT
      )
    `);
    await db.execute(`
      CREATE TABLE IF NOT EXISTS identities_metadata_v1 (
        agent_id TEXT PRIMARY KEY, metadata_json TEXT, revision BIGINT, updated_at BIGINT
      )
    `);
  }

  if (await tableExists(db, "runtime_descriptors")) {
    await db.execute(`
      CREATE VIEW IF NOT EXISTS core_shared_runtime_status_v1 AS
      SELECT
        runtime_id, session_id, agent_id, harness, mode, backend, status,
        started_at, updated_at, NULL AS account_ref, NULL AS account_login_handle,
        model_report_revision, 0 AS supervision_revision,
        model_report_json, supervision_report_json
      FROM runtime_descriptors
    `);
    await db.execute(`
      CREATE VIEW IF NOT EXISTS core_shared_sessions_v1 AS
      SELECT
        COALESCE(session_id, runtime_id) AS session_id, agent_id, NULL AS project,
        NULL AS name, harness, cwd, status AS presence,
        CASE WHEN status != 'stopped' THEN 1 ELSE 0 END AS active,
        started_at, CASE WHEN status = 'stopped' THEN updated_at ELSE NULL END AS stopped_at
      FROM runtime_descriptors
    `);
  } else {
    await db.execute(`
      CREATE TABLE IF NOT EXISTS core_shared_runtime_status_v1 (
        runtime_id TEXT PRIMARY KEY, session_id TEXT, agent_id TEXT, harness TEXT,
        mode TEXT, backend TEXT, status TEXT, started_at BIGINT, updated_at BIGINT,
        account_ref TEXT, model_report_revision BIGINT, supervision_revision BIGINT,
        model_report_json TEXT, supervision_report_json TEXT
      )
    `);
    await db.execute(`
      CREATE TABLE IF NOT EXISTS core_shared_sessions_v1 (
        session_id TEXT PRIMARY KEY, agent_id TEXT, project TEXT, name TEXT,
        harness TEXT, cwd TEXT, presence TEXT, active BIGINT,
        started_at BIGINT, stopped_at BIGINT
      )
    `);
  }
}
