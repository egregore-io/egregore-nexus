import { createClient, type Client } from "@libsql/client";
import { collectClosedSqliteHandles } from "../../../test-fixtures/closedSqliteHandles";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";

import {
  CURRENT_GATEWAY_SCHEMA_NAME,
  CURRENT_GATEWAY_SCHEMA_VERSION,
  ensureProjectionEventsRetentionIndex,
  migrateGatewayStore,
} from "./migrations";
import { GATEWAY_CANONICAL_TABLES } from "./schema";
import { currentHuman } from "../identity/human";

describe("Gateway v0.1.0 store baseline", () => {
  it("validates processing indexes and columns instead of trusting a v9 marker alone", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await migrateGatewayStore(db); await db.execute("DROP INDEX idx_processing_jobs_lane");
      await expect(migrateGatewayStore(db)).rejects.toThrow("idx_processing_jobs_lane");
      await db.execute("CREATE INDEX idx_processing_jobs_lane ON processing_jobs(lane,sequence)");
      await db.execute("ALTER TABLE processing_handoffs DROP COLUMN byte_count");
      await expect(migrateGatewayStore(db)).rejects.toThrow("byte_count");
    } finally { db.close(); }
  });
  it("upgrades v8 durable processing additively and rolls back an ignored marker", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await migrateGatewayStore(db);
      await db.execute("INSERT INTO logs(ts,level,scope,message) VALUES(1,'info','test','retain')");
      await db.execute("DROP TABLE IF EXISTS processing_jobs");
      await db.execute("DROP TABLE IF EXISTS processing_handoffs");
      await db.execute("DROP TABLE IF EXISTS hotcache_cursors");
      await db.execute("DROP TABLE IF EXISTS hotcache_gaps");
      await db.execute("DROP TABLE IF EXISTS hook_verdicts");
      await db.execute("UPDATE gateway_schema_migrations SET version=8,name='v0.1.6_runtime_model_reports'");
      await db.execute("CREATE TRIGGER ignore_processing_marker BEFORE UPDATE ON gateway_schema_migrations BEGIN SELECT RAISE(IGNORE); END");
      await expect(migrateGatewayStore(db)).rejects.toThrow();
      expect(await tableExists(db, "processing_jobs")).toBe(false);
      expect((await db.execute("SELECT version FROM gateway_schema_migrations")).rows[0]?.version).toBe(8);
      await db.execute("DROP TRIGGER ignore_processing_marker");
      await migrateGatewayStore(db);
      expect(await tableExists(db, "processing_jobs")).toBe(true);
      expect(await tableExists(db, "processing_handoffs")).toBe(true);
      expect(await tableExists(db, "hotcache_cursors")).toBe(true);
      expect(await tableExists(db, "hotcache_gaps")).toBe(true);
      expect(await tableExists(db, "hook_verdicts")).toBe(true);
      expect(await singleText(db, "SELECT message FROM logs")).toBe("retain");
    } finally { db.close(); }
  });
  it("upgrades v9 stores additively to v10 hotcache_cursors/hotcache_gaps and v11 hook_verdicts, rolling back an ignored marker", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await migrateGatewayStore(db);
      await db.execute("INSERT INTO logs(ts,level,scope,message) VALUES(1,'info','test','retain-v9')");
      await db.execute("DROP TABLE IF EXISTS hotcache_cursors");
      await db.execute("DROP TABLE IF EXISTS hotcache_gaps");
      await db.execute("DROP TABLE IF EXISTS hook_verdicts");
      await db.execute("UPDATE gateway_schema_migrations SET version=9,name='local_processing_state_v1'");
      await db.execute("CREATE TRIGGER ignore_hotcache_marker BEFORE UPDATE ON gateway_schema_migrations BEGIN SELECT RAISE(IGNORE); END");
      await expect(migrateGatewayStore(db)).rejects.toThrow();
      expect(await tableExists(db, "hotcache_cursors")).toBe(false);
      expect(await tableExists(db, "hotcache_gaps")).toBe(false);
      expect(await tableExists(db, "hook_verdicts")).toBe(false);
      expect((await db.execute("SELECT version FROM gateway_schema_migrations")).rows[0]?.version).toBe(9);
      await db.execute("DROP TRIGGER ignore_hotcache_marker");
      await migrateGatewayStore(db);
      expect(await tableExists(db, "hotcache_cursors")).toBe(true);
      expect(await tableExists(db, "hotcache_gaps")).toBe(true);
      expect(await tableExists(db, "hook_verdicts")).toBe(true);
      expect((await db.execute("SELECT version, name FROM gateway_schema_migrations")).rows[0]).toMatchObject({
        version: CURRENT_GATEWAY_SCHEMA_VERSION,
        name: CURRENT_GATEWAY_SCHEMA_NAME,
      });
      expect(await singleText(db, "SELECT message FROM logs")).toBe("retain-v9");
      // Fail closed if hotcache_gaps index is dropped on a current store.
      await db.execute("DROP INDEX idx_hotcache_gaps_consumer");
      await expect(migrateGatewayStore(db)).rejects.toThrow("idx_hotcache_gaps_consumer");
    } finally { db.close(); }
  });
  it("upgrades v10 stores additively to v11 hook_verdicts, rolls back an ignored marker, and fails closed on missing index/column", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await migrateGatewayStore(db);
      await db.execute("INSERT INTO logs(ts,level,scope,message) VALUES(1,'info','test','retain-v10')");
      await db.execute("DROP TABLE IF EXISTS hook_verdicts");
      await db.execute("UPDATE gateway_schema_migrations SET version=10,name='hotcache_cursors_v1'");
      await db.execute("CREATE TRIGGER ignore_verdicts_marker BEFORE UPDATE ON gateway_schema_migrations BEGIN SELECT RAISE(IGNORE); END");
      await expect(migrateGatewayStore(db)).rejects.toThrow();
      expect(await tableExists(db, "hook_verdicts")).toBe(false);
      expect((await db.execute("SELECT version FROM gateway_schema_migrations")).rows[0]?.version).toBe(10);
      await db.execute("DROP TRIGGER ignore_verdicts_marker");
      await migrateGatewayStore(db);
      expect(await tableExists(db, "hook_verdicts")).toBe(true);
      expect((await db.execute("SELECT version, name FROM gateway_schema_migrations")).rows[0]).toMatchObject({
        version: CURRENT_GATEWAY_SCHEMA_VERSION,
        name: CURRENT_GATEWAY_SCHEMA_NAME,
      });
      expect(await singleText(db, "SELECT message FROM logs")).toBe("retain-v10");
      await db.execute("DROP INDEX idx_hook_verdicts_lane_seq");
      await expect(migrateGatewayStore(db)).rejects.toThrow("idx_hook_verdicts_lane_seq");
      await db.execute("CREATE INDEX idx_hook_verdicts_lane_seq ON hook_verdicts(lane_key, seq, id)");
      await db.execute("ALTER TABLE hook_verdicts DROP COLUMN diff_summary_json");
      await expect(migrateGatewayStore(db)).rejects.toThrow("hook_verdicts.diff_summary_json");
    } finally { db.close(); }
  });
  it.each(["reason", "diff_summary_json"])(
    "refuses an incompatible pre-existing v11 %s column without advancing v10 or mutating data/schema",
    async (column) => {
      const db = createClient({ url: ":memory:" });
      try {
        await migrateGatewayStore(db);
        const tableSql = await singleText(db, "SELECT sql FROM sqlite_master WHERE type='table' AND name='hook_verdicts'");
        await db.execute("DROP TABLE hook_verdicts");
        await db.execute(tableSql.replace(`${column} TEXT`, `${column} INTEGER`));
        // One index predates the upgrade; the other would be added by it. Both
        // indexed field sets remain intact, isolating the unindexed collision.
        await db.execute("CREATE INDEX idx_hook_verdicts_lane_seq ON hook_verdicts(lane_key, seq, id)");
        await db.execute("INSERT INTO hook_verdicts(lane_key,seq,invocation_id,hook_id,verdict,reason,timed_out,duration_ms,raw_sha256,diff_summary_json,created_ms) VALUES('lane',1,'inv','hook','block',7,0,1,'digest',9,1)");
        await db.execute("INSERT INTO logs(ts,level,scope,message) VALUES(1,'info','test','preserve-partial-v11')");
        await db.execute("UPDATE gateway_schema_migrations SET version=10,name='hotcache_cursors_v1'");
        const schemaBefore = (await db.execute("SELECT type,name,tbl_name,sql FROM sqlite_master ORDER BY name")).rows;
        const markerBefore = (await db.execute("SELECT * FROM gateway_schema_migrations")).rows;
        const dataBefore = (await db.execute("SELECT * FROM hook_verdicts")).rows;
        const logsBefore = (await db.execute("SELECT * FROM logs")).rows;

        await expect(migrateGatewayStore(db)).rejects.toThrow();
        expect((await db.execute("SELECT * FROM gateway_schema_migrations")).rows).toEqual(markerBefore);
        expect((await db.execute("SELECT * FROM hook_verdicts")).rows).toEqual(dataBefore);
        expect((await db.execute("SELECT * FROM logs")).rows).toEqual(logsBefore);
        expect((await db.execute("SELECT type,name,tbl_name,sql FROM sqlite_master ORDER BY name")).rows).toEqual(schemaBefore);
        expect((await db.execute("SELECT name FROM sqlite_temp_master WHERE name LIKE 'hook_verdicts_%guard'")).rows).toEqual([]);
      } finally { db.close(); }
    },
  );

  it("completes a compatible pre-existing v11 table and preserves it on ignored v10 marker writes", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await migrateGatewayStore(db);
      await db.execute("INSERT INTO hook_verdicts(lane_key,seq,invocation_id,hook_id,verdict,timed_out,duration_ms,raw_sha256,created_ms) VALUES('lane',1,'inv','hook','allow',0,1,'digest',1)");
      await db.execute("DROP INDEX idx_hook_verdicts_hook_created");
      await db.execute("UPDATE gateway_schema_migrations SET version=10,name='hotcache_cursors_v1'");
      await db.execute("CREATE TRIGGER ignore_partial_verdicts_marker BEFORE UPDATE ON gateway_schema_migrations BEGIN SELECT RAISE(IGNORE); END");
      const rowsBefore = (await db.execute("SELECT * FROM hook_verdicts")).rows;
      const markerBefore = (await db.execute("SELECT * FROM gateway_schema_migrations")).rows;
      await expect(migrateGatewayStore(db)).rejects.toThrow();
      expect((await db.execute("SELECT * FROM gateway_schema_migrations")).rows).toEqual(markerBefore);
      expect((await db.execute("SELECT * FROM hook_verdicts")).rows).toEqual(rowsBefore);
      expect((await db.execute("SELECT name FROM sqlite_master WHERE name='idx_hook_verdicts_hook_created'")).rows).toEqual([]);
      await db.execute("DROP TRIGGER ignore_partial_verdicts_marker");
      await migrateGatewayStore(db);
      await migrateGatewayStore(db);
      expect((await db.execute("SELECT version,name FROM gateway_schema_migrations")).rows).toEqual([
        expect.objectContaining({ version: CURRENT_GATEWAY_SCHEMA_VERSION, name: CURRENT_GATEWAY_SCHEMA_NAME }),
      ]);
      expect((await db.execute("SELECT * FROM hook_verdicts")).rows).toEqual(rowsBefore);
      expect((await db.execute("PRAGMA index_info(idx_hook_verdicts_hook_created)")).rows.map(row => row.name)).toEqual(["hook_id", "created_ms"]);
    } finally { db.close(); }
  });

  it("rolls back model columns when marker validation fails after an ignored write", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await migrateGatewayStore(db);
      await db.batch([
        "ALTER TABLE runtime_descriptors DROP COLUMN model_report_revision",
        "ALTER TABLE runtime_descriptors DROP COLUMN model_report_json",
        "UPDATE gateway_schema_migrations SET version=7,name='v0.1.6_transport_host'",
        "CREATE TRIGGER ignore_model_marker BEFORE UPDATE ON gateway_schema_migrations BEGIN SELECT RAISE(IGNORE); END",
      ], "write");
      await expect(migrateGatewayStore(db)).rejects.toThrow();
      expect(await columnNames(db, "runtime_descriptors")).not.toContain("model_report_revision");
      expect(await columnNames(db, "runtime_descriptors")).not.toContain("model_report_json");
      expect((await db.execute("SELECT version FROM gateway_schema_migrations")).rows[0]?.version).toBe(7);
      await db.execute("DROP TRIGGER ignore_model_marker");
      await migrateGatewayStore(db);
    } finally { db.close(); }
  });

  it("reopens persisted report columns and fails closed on corrupt revision/JSON pairs", async () => {
    const directory = mkdtempSync(join(tmpdir(), "nexus-model-migration-"));
    const url = `file:${join(directory, "gateway.db")}`;
    let db = createClient({ url });
    try {
      await migrateGatewayStore(db);
      await db.execute("INSERT INTO runtime_descriptors(runtime_id,agent_id,harness,mode,status,updated_at) VALUES('retain','a','test','headless','online',1)");
      db.close();
      db = createClient({ url });
      await migrateGatewayStore(db);
      expect((await db.execute("SELECT model_report_revision,model_report_json FROM runtime_descriptors")).rows).toMatchObject([{model_report_revision:0,model_report_json:null}]);
      await db.execute("UPDATE runtime_descriptors SET model_report_revision=2");
      await expect(migrateGatewayStore(db)).rejects.toThrow("invalid stored model report/revision pair");
      expect((await db.execute("SELECT model_report_revision FROM runtime_descriptors")).rows[0]?.model_report_revision).toBe(2);
    } finally { db.close(); await collectClosedSqliteHandles(); rmSync(directory, {recursive:true,force:true}); }
  });

  it("adds model report columns to v7 atomically, preserving rows and reopening", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await migrateGatewayStore(db);
      expect(await columnNames(db, "runtime_descriptors")).toEqual(expect.arrayContaining(["model_report_revision", "model_report_json"]));
      await db.execute("ALTER TABLE runtime_descriptors DROP COLUMN model_report_revision");
      await db.execute("ALTER TABLE runtime_descriptors DROP COLUMN model_report_json");
      await db.execute("UPDATE gateway_schema_migrations SET version=7,name='v0.1.6_transport_host'");
      await db.execute("INSERT INTO runtime_descriptors(runtime_id,agent_id,harness,mode,status,updated_at) VALUES('retain','a','test','headless','online',1)");
      await db.execute("CREATE TRIGGER reject_model_marker BEFORE UPDATE ON gateway_schema_migrations BEGIN SELECT RAISE(ABORT,'model marker failure'); END");
      await expect(migrateGatewayStore(db)).rejects.toThrow("model marker failure");
      expect(await columnNames(db, "runtime_descriptors")).not.toContain("model_report_revision");
      expect((await db.execute("SELECT version FROM gateway_schema_migrations")).rows[0]?.version).toBe(7);
      await db.execute("DROP TRIGGER reject_model_marker");
      await migrateGatewayStore(db);
      await migrateGatewayStore(db);
      expect((await db.execute("SELECT runtime_id,model_report_revision,model_report_json FROM runtime_descriptors")).rows).toMatchObject([{runtime_id:"retain", model_report_revision:0, model_report_json:null}]);
    } finally { db.close(); }
  });

  it("creates one complete named baseline and reopens idempotently", async () => {
    const db = createClient({ url: ":memory:" });

    await migrateGatewayStore(db);
    await migrateGatewayStore(db);

    const tables = await db.execute(
      "SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name",
    );
    const names = new Set(tables.rows.map((row) => String(row.name)));
    for (const table of GATEWAY_CANONICAL_TABLES) expect(names.has(table)).toBe(true);
    expect(names.has("projects")).toBe(false);
    expect(names.has("project_threads")).toBe(false);
    expect(names.has("hook_pipeline_evaluations")).toBe(true);
    expect(names.has("hook_handler_executions")).toBe(true);
    expect(names.has("hook_receipt_completion")).toBe(true);
    expect(await columnNames(db, "hook_pipeline_evaluations")).toContain("result_json");
    expect(await columnNames(db, "hook_handler_executions")).toContain("result_json");
    expect(await columnNames(db, "rest_bearer_token")).toEqual(expect.arrayContaining([
      "actor_session_id",
      "actor_agent_id",
      "actor_runtime_id",
      "actor_client_key",
    ]));

    const versions = await db.execute(
      "SELECT version, name FROM gateway_schema_migrations ORDER BY version",
    );
    expect(versions.rows).toMatchObject([
      { version: CURRENT_GATEWAY_SCHEMA_VERSION, name: CURRENT_GATEWAY_SCHEMA_NAME },
    ]);
    db.close();
  });

  it("upgrades the complete v0.1.0 baseline additively without losing data", async () => {
    const db = createClient({ url: ":memory:" });
    await createInitialGatewayStoreForTest(db);
    await db.execute("INSERT INTO logs (ts, level, scope, message) VALUES (1, 'info', 'test', 'keep')");

    await migrateGatewayStore(db);

    expect(await singleText(db, "SELECT message FROM logs")).toBe("keep");
    expect(await tableExists(db, "hook_pipeline_evaluations")).toBe(true);
    const versions = await db.execute(
      "SELECT version, name FROM gateway_schema_migrations ORDER BY version",
    );
    expect(versions.rows).toMatchObject([
      { version: CURRENT_GATEWAY_SCHEMA_VERSION, name: CURRENT_GATEWAY_SCHEMA_NAME },
    ]);
    db.close();
  });

  it("backfills immutable human ids, principals, and live sessions without invalidating cookies", async () => {
    const db = createClient({ url: ":memory:" });
    await createInitialGatewayStoreForTest(db);
    await db.execute({
      sql: `INSERT INTO human_user
              (name_key, name, password_hash, client_key, project, daemon_session_id,
               created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
      args: ["legacy", "Legacy Human", "hash", "ck_legacy", "default", "s_legacy", 1, 1],
    });
    await db.execute({
      sql: `INSERT INTO human_session
              (cookie_token, name, client_key, project, daemon_session_id, created_at)
            VALUES (?, ?, ?, ?, ?, ?)`,
      args: ["cookie_legacy", "Legacy Human", "ck_legacy", "default", "s_legacy", 1],
    });

    await migrateGatewayStore(db);

    const user = (await db.execute(
      "SELECT human_user_id, name, client_key FROM human_user WHERE name_key = 'legacy'",
    )).rows[0]!;
    expect(String(user.human_user_id)).toMatch(/^hu_[a-f0-9]{24}$/);
    expect(user).toMatchObject({ name: "Legacy Human", client_key: "ck_legacy" });

    const session = (await db.execute(
      "SELECT human_user_id, principal_id FROM human_session WHERE name = 'Legacy Human'",
    )).rows[0]!;
    expect(session.human_user_id).toBe(user.human_user_id);
    expect(String(session.principal_id)).toMatch(/^h_[a-f0-9]{24}$/);

    const principal = (await db.execute({
      sql: "SELECT principal_id, kind, access FROM principals WHERE principal_id = ?",
      args: [String(session.principal_id)],
    })).rows[0]!;
    expect(principal).toMatchObject({
      principal_id: session.principal_id,
      kind: "local.human",
      access: "admin",
    });

    await expect(currentHuman("cookie_legacy", { db })).resolves.toMatchObject({
      name: "Legacy Human",
      clientKey: "ck_legacy",
      sessionId: "s_legacy",
      humanUserId: user.human_user_id,
      principalId: session.principal_id,
    });
    db.close();
  });

  it("upgrades the receipt-era hook schema with replay results", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await db.batch([
      "ALTER TABLE hook_pipeline_evaluations DROP COLUMN result_json",
      "ALTER TABLE runtime_descriptors DROP COLUMN model_report_revision",
      "ALTER TABLE runtime_descriptors DROP COLUMN model_report_json",
      "ALTER TABLE hook_handler_executions DROP COLUMN result_json",
      "ALTER TABLE rest_bearer_token DROP COLUMN actor_session_id",
      "ALTER TABLE rest_bearer_token DROP COLUMN actor_agent_id",
      "ALTER TABLE rest_bearer_token DROP COLUMN actor_runtime_id",
      "ALTER TABLE rest_bearer_token DROP COLUMN actor_client_key",
      `UPDATE gateway_schema_migrations
       SET version = 3, name = 'v0.1.5_message_hook_receipts'`,
    ], "write");

    await migrateGatewayStore(db);

    expect(await columnNames(db, "hook_pipeline_evaluations")).toContain("result_json");
    expect(await columnNames(db, "hook_handler_executions")).toContain("result_json");
    const marker = await db.execute("SELECT version, name FROM gateway_schema_migrations");
    expect(marker.rows).toMatchObject([
      { version: CURRENT_GATEWAY_SCHEMA_VERSION, name: CURRENT_GATEWAY_SCHEMA_NAME },
    ]);
    db.close();
  });

  it("upgrades resumable hooks with bearer authority fields", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await db.batch([
      "ALTER TABLE runtime_descriptors DROP COLUMN model_report_revision",
      "ALTER TABLE runtime_descriptors DROP COLUMN model_report_json",
      "ALTER TABLE rest_bearer_token DROP COLUMN actor_session_id",
      "ALTER TABLE rest_bearer_token DROP COLUMN actor_agent_id",
      "ALTER TABLE rest_bearer_token DROP COLUMN actor_runtime_id",
      "ALTER TABLE rest_bearer_token DROP COLUMN actor_client_key",
      `UPDATE gateway_schema_migrations
       SET version = 4, name = 'v0.1.5_resumable_message_hooks'`,
    ], "write");

    await migrateGatewayStore(db);

    expect(await columnNames(db, "rest_bearer_token")).toEqual(expect.arrayContaining([
      "actor_session_id",
      "actor_agent_id",
      "actor_runtime_id",
      "actor_client_key",
    ]));
    const marker = await db.execute("SELECT version, name FROM gateway_schema_migrations");
    expect(marker.rows).toMatchObject([
      { version: CURRENT_GATEWAY_SCHEMA_VERSION, name: CURRENT_GATEWAY_SCHEMA_NAME },
    ]);
    db.close();
  });

  it("chains the v0.1.6 principal marker into the transport-host schema", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await db.batch([
      "DROP TABLE transport_outbox",
      "ALTER TABLE runtime_descriptors DROP COLUMN model_report_revision",
      "ALTER TABLE runtime_descriptors DROP COLUMN model_report_json",
      "DROP TABLE transport_ingress",
      `UPDATE gateway_schema_migrations
       SET version = 6, name = 'v0.1.6_principals_and_transport_bindings'`,
    ], "write");

    await migrateGatewayStore(db);

    expect(await tableExists(db, "transport_ingress")).toBe(true);
    expect(await tableExists(db, "transport_outbox")).toBe(true);
    const marker = await db.execute("SELECT version, name FROM gateway_schema_migrations");
    expect(marker.rows).toMatchObject([
      { version: CURRENT_GATEWAY_SCHEMA_VERSION, name: CURRENT_GATEWAY_SCHEMA_NAME },
    ]);
    db.close();
  });

  it("rejects the pre-release v1/v2 ladder without changing it", async () => {
    const db = createClient({ url: ":memory:" });
    await db.batch(
      [
        `CREATE TABLE gateway_schema_migrations (
          version INTEGER PRIMARY KEY, name TEXT NOT NULL, applied_at INTEGER NOT NULL
        )`,
        "INSERT INTO gateway_schema_migrations VALUES (1, 'canonical_gateway_store', 1)",
        "INSERT INTO gateway_schema_migrations VALUES (2, 'projection_quarantine', 2)",
        "CREATE TABLE pre_release_sentinel(value TEXT NOT NULL)",
        "INSERT INTO pre_release_sentinel VALUES ('preserve-me')",
      ],
      "write",
    );

    await expect(migrateGatewayStore(db)).rejects.toThrow(/pre-release.*fresh v0\.1\.0/i);
    expect(await singleText(db, "SELECT value FROM pre_release_sentinel")).toBe("preserve-me");
    const versions = await db.execute(
      "SELECT version, name FROM gateway_schema_migrations ORDER BY version",
    );
    expect(versions.rows).toHaveLength(2);
    db.close();
  });

  it("rejects unmarked non-empty stores without renaming or adding tables", async () => {
    const db = createClient({ url: ":memory:" });
    await db.batch(
      [
        `CREATE TABLE conversations (
          id TEXT PRIMARY KEY, kind TEXT NOT NULL, title TEXT, updated_at INTEGER NOT NULL
        )`,
        "INSERT INTO conversations VALUES ('dm:alpha', 'dm', 'Alpha', 10)",
      ],
      "write",
    );

    await expect(migrateGatewayStore(db)).rejects.toThrow(/unrecognized non-empty/i);
    expect(await tableExists(db, "conversations")).toBe(true);
    expect(await tableExists(db, "rendered_conversations")).toBe(false);
    expect(await tableExists(db, "gateway_schema_migrations")).toBe(false);
    db.close();
  });

  it("fails closed when a named baseline is missing a required object", async () => {
    const db = createClient({ url: ":memory:" });
    await migrateGatewayStore(db);
    await db.execute("DROP TABLE bus_messages");

    await expect(migrateGatewayStore(db)).rejects.toThrow(
      /incomplete v0\.1\.0 Gateway schema.*bus_messages/i,
    );
    db.close();
  });

  it("adds hook_receipt_completion.merge_attempts idempotently to an existing v9 store with zero data loss", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await migrateGatewayStore(db);
      await db.execute("ALTER TABLE hook_receipt_completion DROP COLUMN merge_attempts");
      await db.execute({
        sql: `INSERT INTO hook_receipt_completion
              (message_id, invocation_id, state, claimed_at, completed_at, metadata_patch_json, executed_by_json, last_error, attempts)
              VALUES ('m_legacy_v9', 'hr_legacy_v9', 'merge_pending', 100, 101, '{"ok":true}', '[]', 'transient', 2)`,
        args: [],
      });
      expect(await columnNames(db, "hook_receipt_completion")).not.toContain("merge_attempts");

      await migrateGatewayStore(db);
      await migrateGatewayStore(db);

      expect(await columnNames(db, "hook_receipt_completion")).toContain("merge_attempts");
      const row = (await db.execute(
        "SELECT message_id, state, attempts, merge_attempts, last_error FROM hook_receipt_completion WHERE message_id = 'm_legacy_v9'",
      )).rows[0];
      expect(row).toMatchObject({
        message_id: "m_legacy_v9",
        state: "merge_pending",
        attempts: 2,
        merge_attempts: 0,
        last_error: "transient",
      });
    } finally {
      db.close();
    }
  });

  it("adds projection_after_commit_obligations idempotently to an existing v9 store with zero data loss and validates its schema", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await migrateGatewayStore(db);
      await db.execute("INSERT INTO logs (ts, level, scope, message) VALUES (1, 'info', 'test', 'retain_r3')");
      await db.execute("DROP TABLE projection_after_commit_obligations");
      expect(await tableExists(db, "projection_after_commit_obligations")).toBe(false);

      await migrateGatewayStore(db);
      await migrateGatewayStore(db);

      expect(await tableExists(db, "projection_after_commit_obligations")).toBe(true);
      expect(await columnNames(db, "projection_after_commit_obligations")).toEqual(
        expect.arrayContaining([
          "event_id",
          "daemon_epoch",
          "seq",
          "kind",
          "message_id",
          "event_json",
          "state",
          "attempts",
          "last_error",
          "created_at",
          "updated_at",
        ]),
      );
      expect(await singleText(db, "SELECT message FROM logs")).toBe("retain_r3");

      // Fail closed if a required column is dropped on an existing table.
      await db.execute("ALTER TABLE projection_after_commit_obligations DROP COLUMN event_json");
      await expect(migrateGatewayStore(db)).rejects.toThrow("projection_after_commit_obligations.event_json");
    } finally {
      db.close();
    }
  });

  it("creates and validates agent_metadata on fresh and existing v12 stores", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await migrateGatewayStore(db);
      expect(await tableExists(db, "agent_metadata")).toBe(true);
      expect(await columnNames(db, "agent_metadata")).toEqual([
        "agent_id",
        "metadata_json",
        "revision",
        "updated_at",
      ]);

      await db.execute("DROP TABLE agent_metadata");
      await migrateGatewayStore(db);
      expect(await tableExists(db, "agent_metadata")).toBe(true);

      await db.execute("ALTER TABLE agent_metadata DROP COLUMN revision");
      await expect(migrateGatewayStore(db)).rejects.toThrow("agent_metadata.revision");
    } finally {
      db.close();
    }
  });

  it("creates and validates the MCP ACL tables on fresh and existing v12 stores", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await migrateGatewayStore(db);
      expect(await columnNames(db, "mcp_acl")).toEqual(["id", "revision", "doc_json", "updated_at", "updated_by"]);
      expect(await columnNames(db, "mcp_acl_audit")).toEqual(["id", "revision", "actor", "at", "doc_json", "changes_json"]);
      expect(await columnNames(db, "mcp_access_denials")).toEqual([
        "id", "at", "subject", "resource", "action", "reason", "decided_by_json",
      ]);
      await expect(db.execute("INSERT INTO mcp_acl VALUES (2, 1, '{}', 1, 'x')")).rejects.toThrow();

      await db.execute("DROP TABLE mcp_acl_audit");
      await db.execute("DROP TABLE mcp_access_denials");
      await migrateGatewayStore(db);
      expect(await tableExists(db, "mcp_acl_audit")).toBe(true);
      expect(await tableExists(db, "mcp_access_denials")).toBe(true);

      await db.execute("ALTER TABLE mcp_acl_audit DROP COLUMN changes_json");
      await expect(migrateGatewayStore(db)).rejects.toThrow("mcp_acl_audit.changes_json");
    } finally {
      db.close();
    }
  });

  it("creates and validates owner device and default-off remote_access_policy tables on fresh and existing v12 stores", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await migrateGatewayStore(db);
      for (const table of [
        "owner_devices",
        "device_enrollments",
        "device_grants",
        "device_challenges",
        "device_sessions",
        "access_audit",
        "remote_access_policy",
      ]) {
        expect(await tableExists(db, table)).toBe(true);
      }
      const policy = (await db.execute("SELECT enabled, carrier_mode, policy_revision FROM remote_access_policy WHERE id = 1")).rows[0];
      expect(policy).toMatchObject({ enabled: 0, carrier_mode: "direct", policy_revision: 1 });

      await db.execute("DROP TABLE remote_access_policy");
      await migrateGatewayStore(db);
      expect(await tableExists(db, "remote_access_policy")).toBe(true);

      await db.execute("ALTER TABLE owner_devices DROP COLUMN key_epoch");
      await expect(migrateGatewayStore(db)).rejects.toThrow("owner_devices.key_epoch");
    } finally {
      db.close();
    }
  });

  it("enforces partial unique index on peer_links.remote_node_id across fresh and legacy stores", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await migrateGatewayStore(db);

      // Multiple NULL remote_node_id rows (legacy/unpinned links) are allowed.
      await db.execute(
        `INSERT INTO peer_links
         (node_name, link_id, direction, mode, approval_state, generation, token_hash, status, roster_synced, roster_revision, remote_node_id, created_at, updated_at)
         VALUES ('alpha', 'lnk_alpha', 'inbound', 'owner', 'approved', 1, 'h1', 'disconnected', 0, 0, NULL, 1, 1)`,
      );
      await db.execute(
        `INSERT INTO peer_links
         (node_name, link_id, direction, mode, approval_state, generation, token_hash, status, roster_synced, roster_revision, remote_node_id, created_at, updated_at)
         VALUES ('beta', 'lnk_beta', 'inbound', 'owner', 'approved', 1, 'h2', 'disconnected', 0, 0, NULL, 1, 1)`,
      );

      // Duplicate non-null remote_node_id fails the unique partial index.
      await db.execute(
        `INSERT INTO peer_links
         (node_name, link_id, direction, mode, approval_state, generation, token_hash, status, roster_synced, roster_revision, remote_node_id, created_at, updated_at)
         VALUES ('gamma', 'lnk_gamma', 'inbound', 'owner', 'approved', 1, 'h3', 'disconnected', 0, 0, '11111111-1111-4111-8111-111111111111', 1, 1)`,
      );
      await expect(
        db.execute(
          `INSERT INTO peer_links
           (node_name, link_id, direction, mode, approval_state, generation, token_hash, status, roster_synced, roster_revision, remote_node_id, created_at, updated_at)
           VALUES ('delta', 'lnk_delta', 'inbound', 'owner', 'approved', 1, 'h4', 'disconnected', 0, 0, '11111111-1111-4111-8111-111111111111', 1, 1)`,
        ),
      ).rejects.toThrow(/UNIQUE/i);

      // Simulate a legacy DB missing idx_peer_links_remote_node_id, idx_peer_links_link_id,
      // link_id backfill, and containing a non-UUID remote_node_id.
      await db.execute("DROP INDEX idx_peer_links_remote_node_id");
      await db.execute("DROP INDEX idx_peer_links_link_id");
      await db.execute("UPDATE peer_links SET remote_node_id = 'alpha', link_id = '' WHERE node_name = 'alpha'");
      await migrateGatewayStore(db);

      const alphaRow = await db.execute(
        "SELECT remote_node_id, wire_node_name, link_id FROM peer_links WHERE node_name = 'alpha'",
      );
      expect(alphaRow.rows[0]?.remote_node_id).toBeNull();
      expect(alphaRow.rows[0]?.wire_node_name).toBeNull();
      expect(alphaRow.rows[0]?.link_id).toBe("alpha");
      const idx = await db.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'index' AND name = 'idx_peer_links_remote_node_id'",
      );
      expect(idx.rows).toHaveLength(1);
      const linkIdIdx = await db.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'index' AND name = 'idx_peer_links_link_id'",
      );
      expect(linkIdIdx.rows).toHaveLength(1);
      expect(await tableExists(db, "peer_retired_labels")).toBe(true);
    } finally {
      db.close();
    }
  });

  it("creates idx_projection_events_occurred_at idempotently without perturbing schema version", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await migrateGatewayStore(db);
      const cols = (await db.execute("PRAGMA index_info(idx_projection_events_occurred_at)")).rows
        .map((row) => String(row.name));
      expect(cols).toEqual(["occurred_at", "daemon_epoch", "seq"]);

      await db.execute("DROP INDEX idx_projection_events_occurred_at");
      await ensureProjectionEventsRetentionIndex(db);
      await ensureProjectionEventsRetentionIndex(db);

      const idx = await db.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'index' AND name = 'idx_projection_events_occurred_at'",
      );
      expect(idx.rows).toHaveLength(1);
      expect((await db.execute("SELECT version, name FROM gateway_schema_migrations")).rows).toEqual([
        { version: CURRENT_GATEWAY_SCHEMA_VERSION, name: CURRENT_GATEWAY_SCHEMA_NAME },
      ]);
    } finally {
      db.close();
    }
  });

  it("creates, validates, and backfills projection_epoch_watermarks for legacy stores", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await migrateGatewayStore(db);
      expect(await columnNames(db, "projection_epoch_watermarks")).toEqual([
        "source",
        "daemon_epoch",
        "max_seq",
        "retired_at",
        "updated_at",
      ]);

      // Simulate a legacy DB that has active cursor + prior-epoch events before watermark table existed.
      await db.execute("DROP TABLE projection_epoch_watermarks");
      await db.execute(
        `INSERT INTO projection_cursors (source, daemon_epoch, through_seq, updated_at)
         VALUES ('daemon', 'boot-2', 4, 2000)`,
      );
      await db.execute(
        `INSERT INTO projection_events (event_id, daemon_epoch, seq, kind, occurred_at, payload_json)
         VALUES ('ev-old', 'boot-1', 7, 'message.accepted', 1000, '{}')`,
      );
      await db.execute(
        `INSERT INTO projection_events (event_id, daemon_epoch, seq, kind, occurred_at, payload_json)
         VALUES ('ev-cur', 'boot-2', 4, 'message.accepted', 2000, '{}')`,
      );

      await migrateGatewayStore(db);
      await migrateGatewayStore(db);

      const watermarks = (
        await db.execute(
          "SELECT source, daemon_epoch, max_seq, retired_at, updated_at FROM projection_epoch_watermarks ORDER BY daemon_epoch",
        )
      ).rows;
      expect(watermarks).toMatchObject([
        { source: "daemon", daemon_epoch: "boot-1", max_seq: 7, retired_at: 2000, updated_at: 2000 },
        { source: "daemon", daemon_epoch: "boot-2", max_seq: 4, retired_at: null, updated_at: 2000 },
      ]);

      await db.execute("ALTER TABLE projection_epoch_watermarks DROP COLUMN retired_at");
      await expect(migrateGatewayStore(db)).rejects.toThrow("projection_epoch_watermarks.retired_at");
    } finally {
      db.close();
    }
  });

  it("creates, backfills, validates, and maintains projection_events_stats triggers across fresh and legacy stores", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await migrateGatewayStore(db);
      expect(await columnNames(db, "projection_events_stats")).toEqual(["id", "row_count"]);
      expect((await db.execute("SELECT id, row_count FROM projection_events_stats")).rows).toEqual([
        { id: 1, row_count: 0 },
      ]);
      const triggers = (
        await db.execute(
          "SELECT name FROM sqlite_master WHERE type = 'trigger' AND name LIKE 'trg_projection_events_stats_%' ORDER BY name",
        )
      ).rows.map((row) => String(row.name));
      expect(triggers).toEqual([
        "trg_projection_events_stats_delete",
        "trg_projection_events_stats_insert",
      ]);

      // Inserts, individual deletes, and full table clears keep row_count exact.
      for (let seq = 1; seq <= 3; seq += 1) {
        await db.execute({
          sql: `INSERT INTO projection_events (event_id, daemon_epoch, seq, kind, occurred_at, payload_json)
                VALUES (?, 'boot-1', ?, 'message.accepted', ?, '{}')`,
          args: [`ev-${seq}`, seq, seq * 10],
        });
      }
      expect((await db.execute("SELECT row_count FROM projection_events_stats WHERE id = 1")).rows[0]?.row_count).toBe(3);

      await db.execute("DELETE FROM projection_events WHERE event_id = 'ev-1'");
      expect((await db.execute("SELECT row_count FROM projection_events_stats WHERE id = 1")).rows[0]?.row_count).toBe(2);

      await db.execute("DELETE FROM projection_events");
      expect((await db.execute("SELECT row_count FROM projection_events_stats WHERE id = 1")).rows[0]?.row_count).toBe(0);

      // Simulate a legacy DB containing existing projection_events rows before stats table/triggers existed.
      await db.execute("DROP TRIGGER trg_projection_events_stats_insert");
      await db.execute("DROP TRIGGER trg_projection_events_stats_delete");
      await db.execute("DROP TABLE projection_events_stats");
      for (let seq = 1; seq <= 3; seq += 1) {
        await db.execute({
          sql: `INSERT INTO projection_events (event_id, daemon_epoch, seq, kind, occurred_at, payload_json)
                VALUES (?, 'boot-2', ?, 'message.accepted', ?, '{}')`,
          args: [`legacy-${seq}`, seq, seq * 10],
        });
      }

      await migrateGatewayStore(db);
      await migrateGatewayStore(db);

      expect((await db.execute("SELECT row_count FROM projection_events_stats WHERE id = 1")).rows[0]?.row_count).toBe(3);
      await db.execute(
        `INSERT INTO projection_events (event_id, daemon_epoch, seq, kind, occurred_at, payload_json)
         VALUES ('legacy-4', 'boot-2', 4, 'message.accepted', 40, '{}')`,
      );
      expect((await db.execute("SELECT row_count FROM projection_events_stats WHERE id = 1")).rows[0]?.row_count).toBe(4);
      await db.execute("DELETE FROM projection_events WHERE event_id = 'legacy-2'");
      expect((await db.execute("SELECT row_count FROM projection_events_stats WHERE id = 1")).rows[0]?.row_count).toBe(3);
      await db.execute("DELETE FROM projection_events");
      expect((await db.execute("SELECT row_count FROM projection_events_stats WHERE id = 1")).rows[0]?.row_count).toBe(0);

      // Fail closed if a required column is missing on projection_events_stats.
      await db.execute("DROP TRIGGER IF EXISTS trg_projection_events_stats_insert");
      await db.execute("DROP TRIGGER IF EXISTS trg_projection_events_stats_delete");
      await db.execute("ALTER TABLE projection_events_stats DROP COLUMN row_count");
      await expect(migrateGatewayStore(db)).rejects.toThrow("projection_events_stats.row_count");
    } finally {
      db.close();
    }
  });

  it("adds delivery_outcomes.last_event_id idempotently to fresh and legacy stores without data loss", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await migrateGatewayStore(db);
      expect(await columnNames(db, "delivery_outcomes")).toContain("last_event_id");

      await db.execute("ALTER TABLE delivery_outcomes DROP COLUMN last_event_id");
      await db.execute(
        `INSERT INTO delivery_outcomes
         (message_id, recipient_agent_id, state, attempted_at, settled_at)
         VALUES ('m_legacy', 'a_dest', 'failed', 100, 100)`,
      );

      await migrateGatewayStore(db);
      await migrateGatewayStore(db);

      expect(await columnNames(db, "delivery_outcomes")).toContain("last_event_id");
      expect(
        (await db.execute("SELECT message_id, state, last_event_id FROM delivery_outcomes WHERE message_id = 'm_legacy'")).rows,
      ).toEqual([{ message_id: "m_legacy", state: "failed", last_event_id: null }]);
    } finally {
      db.close();
    }
  });
});

async function tableExists(db: Client, table: string): Promise<boolean> {
  const result = await db.execute({
    sql: "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ? LIMIT 1",
    args: [table],
  });
  return result.rows.length > 0;
}

async function singleText(db: Client, sql: string): Promise<string> {
  const result = await db.execute(sql);
  return String(result.rows[0]?.[0]);
}

async function columnNames(db: Client, table: string): Promise<string[]> {
  const result = await db.execute(`PRAGMA table_info(${table})`);
  return result.rows.map((row) => String(row.name));
}

async function createInitialGatewayStoreForTest(db: Client): Promise<void> {
  const migrations = await import("./migrations");
  await migrations.createInitialGatewayStoreForTest(db);
}
