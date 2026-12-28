import type { Client } from "@libsql/client";
import { applyGatewayDurableTestSchema } from "../../store/tests/durableTestSchema";

const HOOKS_DURABLE_STATEMENTS: readonly string[] = [
  `CREATE TABLE IF NOT EXISTS gateway_hook_verdicts (
    id BIGINT PRIMARY KEY NOT NULL,
    lane_key TEXT NOT NULL,
    seq BIGINT NOT NULL,
    invocation_id TEXT NOT NULL,
    hook_id TEXT NOT NULL,
    verdict TEXT NOT NULL,
    reason TEXT,
    timed_out BIGINT NOT NULL,
    duration_ms BIGINT NOT NULL,
    raw_sha256 TEXT NOT NULL,
    modified_sha256 TEXT,
    diff_summary_json TEXT,
    created_ms BIGINT NOT NULL
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_hook_verdicts_created
    ON gateway_hook_verdicts(created_ms)`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_hook_verdicts_lane_seq
    ON gateway_hook_verdicts(lane_key, seq)`,
  `CREATE TABLE IF NOT EXISTS gateway_hook_pipeline_evaluations (
    evaluation_id TEXT PRIMARY KEY,
    message_id TEXT NOT NULL,
    event TEXT NOT NULL,
    registry_generation TEXT NOT NULL,
    original_message_json TEXT NOT NULL,
    state TEXT NOT NULL,
    started_at BIGINT NOT NULL,
    completed_at BIGINT,
    result_json TEXT
  )`,
  `CREATE UNIQUE INDEX IF NOT EXISTS idx_gateway_hook_pipeline_message_event
    ON gateway_hook_pipeline_evaluations(message_id, event)`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_hook_pipeline_started
    ON gateway_hook_pipeline_evaluations(started_at)`,
  `CREATE TABLE IF NOT EXISTS gateway_hook_handler_executions (
    invocation_id TEXT PRIMARY KEY,
    evaluation_id TEXT NOT NULL,
    hook_id TEXT NOT NULL,
    event TEXT NOT NULL,
    artifact_digest TEXT NOT NULL,
    started_at BIGINT NOT NULL,
    completed_at BIGINT NOT NULL,
    outcome TEXT NOT NULL,
    executed_by_json TEXT NOT NULL,
    result_json TEXT
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_hook_handler_eval
    ON gateway_hook_handler_executions(evaluation_id, started_at)`,
  `CREATE TABLE IF NOT EXISTS gateway_hook_receipt_completion (
    message_id TEXT PRIMARY KEY,
    invocation_id TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'claimed',
    claimed_at BIGINT NOT NULL,
    completed_at BIGINT,
    metadata_patch_json TEXT,
    executed_by_json TEXT,
    merge_acked_at BIGINT,
    last_error TEXT,
    attempts BIGINT NOT NULL DEFAULT 0,
    merge_attempts BIGINT NOT NULL DEFAULT 0
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_hook_receipt_claimed
    ON gateway_hook_receipt_completion(claimed_at)`,
  `CREATE TABLE IF NOT EXISTS gateway_hook_receipt_merge_inflight (
    message_id TEXT PRIMARY KEY,
    owner_id TEXT NOT NULL,
    pid BIGINT NOT NULL,
    acquired_at BIGINT NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS gateway_processing_jobs (
    sequence BIGINT PRIMARY KEY NOT NULL,
    invocation_id TEXT NOT NULL UNIQUE,
    lane TEXT NOT NULL,
    record_json TEXT NOT NULL,
    record_digest TEXT NOT NULL,
    byte_count BIGINT NOT NULL CHECK(byte_count > 0)
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_processing_jobs_lane
    ON gateway_processing_jobs(lane, sequence)`,
  `CREATE TABLE IF NOT EXISTS gateway_processing_handoffs (
    sequence BIGINT PRIMARY KEY NOT NULL,
    handoff_id TEXT NOT NULL UNIQUE,
    lane TEXT NOT NULL,
    record_json TEXT NOT NULL,
    record_digest TEXT NOT NULL,
    byte_count BIGINT NOT NULL CHECK(byte_count > 0)
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_processing_handoffs_lane
    ON gateway_processing_handoffs(lane, sequence)`,
];

const SHARED_VIEW_BRIDGE_STATEMENTS: readonly string[] = [
  `CREATE VIEW IF NOT EXISTS core_shared_thread_messages_v1 AS
   SELECT message_id, kind, from_name, from_agent_id, to_name, to_agent_id,
          thread_id, topic, summary, body, provenance_json, created_at,
          metadata_json, mention_json, NULL AS project
   FROM bus_messages`,
  `CREATE VIEW IF NOT EXISTS identities_directory_v1 AS
   SELECT i.agent_id,
          COALESCE(i.name, i.agent_id) AS name,
          COALESCE(i.tier, 'agent') AS tier,
          'active' AS status,
          (SELECT r.session_id FROM runtime_descriptors r
           WHERE r.agent_id = i.agent_id AND r.status != 'stopped'
           ORDER BY r.updated_at DESC LIMIT 1) AS active_session_id,
          CAST(i.updated_at AS TEXT) AS updated_at
   FROM identities i`,
  `CREATE VIEW IF NOT EXISTS core_shared_sessions_v1 AS
   SELECT COALESCE(r.session_id, r.runtime_id) AS session_id,
          r.agent_id,
          NULL AS project,
          i.name AS name,
          r.harness,
          r.cwd,
          r.status AS presence,
          CASE WHEN r.status != 'stopped' THEN 1 ELSE 0 END AS active,
          r.updated_at AS started_at,
          CASE WHEN r.status = 'stopped' THEN r.updated_at ELSE NULL END AS stopped_at
   FROM runtime_descriptors r
   LEFT JOIN identities i ON i.agent_id = r.agent_id`,
  `CREATE VIEW IF NOT EXISTS core_shared_runtime_status_v1 AS
   SELECT r.runtime_id,
          r.session_id,
          r.agent_id,
          r.harness,
          r.mode,
          r.backend,
          r.status,
          r.updated_at AS started_at,
          r.updated_at,
          NULL AS account_ref,
          NULL AS account_login_handle,
          NULL AS account_login_name,
          COALESCE(r.model_report_revision, 0) AS model_report_revision,
          COALESCE(r.supervision_revision, 0) AS supervision_revision,
          r.model_report_json AS model_report_json,
          r.supervision_report_json AS supervision_report_json
   FROM runtime_descriptors r`,
];

/**
 * Provision the Gateway-owned `gateway_*` hook/processing durable tables and
 * read-only `core_shared_*_v1` / `identities_directory_v1` views on a test DB
 * (without modifying `store/migrations.ts`, which Domain 5 owns).
 */
export async function applyDurableHooksTestSchema(db: Client): Promise<void> {
  if (typeof db.batch === "function") {
    await db.batch([...HOOKS_DURABLE_STATEMENTS], "write");
  } else {
    for (const sql of HOOKS_DURABLE_STATEMENTS) {
      await db.execute(sql);
    }
  }
  await applyGatewayDurableTestSchema(db);
  const tables = await db.execute(
    "SELECT name FROM sqlite_master WHERE type = 'table' AND name IN ('bus_messages', 'identities', 'runtime_descriptors')",
  );
  const existing = new Set(tables.rows.map((r) => String(r.name)));
  if (existing.has("bus_messages")) {
    await db.execute(SHARED_VIEW_BRIDGE_STATEMENTS[0]!);
  }
  if (existing.has("identities") && existing.has("runtime_descriptors")) {
    await db.execute(SHARED_VIEW_BRIDGE_STATEMENTS[1]!);
    await db.execute(SHARED_VIEW_BRIDGE_STATEMENTS[2]!);
    await db.execute(SHARED_VIEW_BRIDGE_STATEMENTS[3]!);
  }
}
