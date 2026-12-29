// @vitest-environment node
import { createHash } from "node:crypto";
import { existsSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { afterEach, describe, expect, it } from "vitest";

import { createImAccount, getImAccount } from "@server/im/accounts";
import { mapImRoom, getImRoom } from "@server/im/rooms";
import { collectLocalAgentSnapshots } from "@server/peer/manager";
import { insertPeerLink, getPeerLink } from "@server/peer/store";
import { enqueueObligationsForMessage, listPendingObligations, settleObligation } from "@server/transport/outbox";
import { setTransportSecret, resolveTransportSecret } from "@server/transport/secrets";
import { bindLane } from "./repos/lane-bindings";
import { insertNotification, getNotification } from "./repos/notifications";
import { GatewayHookVerdictRepo, sha256Hex } from "./repos/hookVerdicts";
import { GatewayHotCacheCursorRepo } from "./repos/hotCacheCursors";
import { GATEWAY_DURABLE_SCHEMA_STATEMENTS } from "./durableSchema";
import { GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS } from "./durableExtendedSchema";
import { allocateDurableSequenceId } from "./durableSequences";
import { addMultisetDigests, LEGACY_GATEWAY_IMPORT_MARKER, LEGACY_GATEWAY_INGRESS_CALLER_PRINCIPAL_MARKER } from "./legacyImport";
import {
  CURRENT_GATEWAY_SCHEMA_NAME,
  CURRENT_GATEWAY_SCHEMA_VERSION,
  parseExpectedGatewaySchemaTables,
  runGatewayPluginLifecycleMigration,
  verifyGatewayPluginDbSchemaColumns,
  verifyGatewayPluginDbSchemaReady,
} from "./migrations";
import { GatewayPluginDbClient, GatewayPluginDbError } from "./pluginDbClient";
import { beginIngress } from "./repos/ingress";
import { currentBearer, issueOperatorBearerToken } from "../identity/bearer";
import { resolveGatewayCaller } from "../auth/requestIdentity";
import {
  closeGatewayStore,
  getGatewayStore,
  isLegacyDefaultGatewayDbEnv,
  shouldUseDaemonPluginDb,
} from "./client";
import { createMigrationAwareHeadlessGatewayServer } from "../gateway/headless";
import {
  createPluginDbClientAdapter,
  getPluginDbAdapterMetadata,
} from "./pluginDbClientAdapter";

function computeSqliteTableDigestForTest(
  sqliteDb: DatabaseSync,
  table: string,
  columns: readonly string[],
): { rowCount: number; digest: string } {
  const colList = columns.map((c) => `"${c}"`).join(", ");
  const rows = sqliteDb.prepare(`SELECT ${colList} FROM "${table}"`).all() as Array<
    Record<string, unknown>
  >;
  const acc = [0n, 0n, 0n, 0n];
  const mask = (1n << 64n) - 1n;
  for (const row of rows) {
    const h = createHash("sha256");
    for (const c of columns) {
      const v = row[c];
      if (v === null || v === undefined) {
        h.update(Buffer.from([0]));
      } else if (typeof v === "number" && Number.isInteger(v)) {
        const b = Buffer.alloc(9);
        b[0] = 1;
        b.writeBigInt64LE(BigInt(v), 1);
        h.update(b);
      } else if (typeof v === "number") {
        const b = Buffer.alloc(9);
        b[0] = 2;
        b.writeDoubleLE(v === 0 ? 0 : v, 1);
        h.update(b);
      } else if (typeof v === "string") {
        const raw = Buffer.from(v, "utf8");
        const hdr = Buffer.alloc(9);
        hdr[0] = 3;
        hdr.writeBigUInt64LE(BigInt(raw.length), 1);
        h.update(hdr);
        h.update(raw);
      } else if (v instanceof Uint8Array) {
        const hdr = Buffer.alloc(9);
        hdr[0] = 4;
        hdr.writeBigUInt64LE(BigInt(v.byteLength), 1);
        h.update(hdr);
        h.update(v);
      } else {
        h.update(Buffer.from([0]));
      }
    }
    const digest = h.digest();
    for (let lane = 0; lane < 4; lane += 1) {
      acc[lane] = (acc[lane]! + digest.readBigUInt64LE(lane * 8)) & mask;
    }
  }
  const out = Buffer.alloc(32);
  for (let lane = 0; lane < 4; lane += 1) {
    out.writeBigUInt64LE(acc[lane]!, lane * 8);
  }
  return { rowCount: rows.length, digest: out.toString("hex") };
}

async function startTransactionalPluginDbDaemon(opts?: {
  initialToken?: string;
  enforceMigrationHook?: boolean;
  legacyDb?: DatabaseSync;
}): Promise<{
  nexusHome: string;
  db: DatabaseSync;
  state: {
    activeToken: string;
    inMigrationHook: boolean;
    migrationBatchCalls: number;
    capabilityTokenCalls: number;
  };
  close: () => Promise<void>;
}> {
  const dir = mkdtempSync(path.join(os.tmpdir(), "gw-adapter-"));
  const sockPath = path.join(dir, "daemon-ipc.sock");
  const db = new DatabaseSync(":memory:");
  const state = {
    activeToken: opts?.initialToken ?? "nx_plg_gateway_prod_boot",
    inMigrationHook: false,
    migrationBatchCalls: 0,
    capabilityTokenCalls: 0,
  };
  const enforceMigrationHook = opts?.enforceMigrationHook ?? true;

  const server = net.createServer((socket) => {
    let buffer = Buffer.alloc(0);
    socket.on("data", (chunk) => {
      buffer = Buffer.concat([buffer, chunk]);
      while (buffer.length >= 4) {
        const len = buffer.readUInt32BE(0);
        if (buffer.length < 4 + len) break;
        const req = JSON.parse(buffer.subarray(4, 4 + len).toString("utf8")) as {
          requestId: string;
          call: { method: string; params: Record<string, unknown> };
        };
        buffer = buffer.subarray(4 + len);

        let reply: Record<string, unknown>;
        try {
          const { method, params } = req.call;
          if (method === "plugin.db.capability_token") {
            if (params.capability !== "gateway.remote") {
              reply = { error: { code: -32003, message: "capability not permitted" } };
            } else {
              state.capabilityTokenCalls += 1;
              reply = {
                result: {
                  pluginId: "gateway",
                  pluginToken: state.activeToken,
                  migrationCompleted: true,
                },
              };
            }
          } else if (method === "plugin.legacy.export_gateway_store") {
            if (enforceMigrationHook && !state.inMigrationHook) {
              reply = { error: { code: -32003, message: "legacy export requires active migration hook" } };
            } else if (!opts?.legacyDb) {
              reply = { result: { present: false, availableTables: [] } };
            } else if (typeof params.table === "string") {
              if (params.mode === "stats") {
                const cols = Array.isArray(params.columns) ? (params.columns as string[]) : [];
                const stats = computeSqliteTableDigestForTest(opts.legacyDb, params.table, cols);
                reply = {
                  result: {
                    present: true,
                    rowCount: stats.rowCount,
                    digest: stats.digest,
                  },
                };
              } else {
                const afterRowid = Number(params.afterRowid ?? 0);
                const limit = Math.max(1, Math.min(Number(params.limit ?? 500), 2000));
                const rawRows = opts.legacyDb
                  .prepare(
                    `SELECT rowid AS _legacy_rowid, * FROM "${params.table}" WHERE rowid > ? ORDER BY rowid ASC LIMIT ?`,
                  )
                  .all(afterRowid, limit + 1) as Array<Record<string, unknown>>;
                const hasMore = rawRows.length > limit;
                const pageRows = hasMore ? rawRows.slice(0, limit) : rawRows;
                const columns =
                  pageRows.length > 0
                    ? Object.keys(pageRows[0]!).filter((c) => c !== "_legacy_rowid")
                    : [];
                const rows = pageRows.map((r) => columns.map((c) => r[c]));
                const nextAfterRowid = hasMore
                  ? Number(pageRows[pageRows.length - 1]!._legacy_rowid)
                  : null;
                reply = {
                  result: {
                    present: true,
                    columns,
                    rows,
                    nextAfterRowid,
                    hasMore,
                  },
                };
              }
            } else {
              const tables = (
                opts.legacyDb
                  .prepare("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name ASC")
                  .all() as Array<{ name: string }>
              ).map((r) => r.name);
              reply = { result: { present: true, availableTables: tables } };
            }
          } else if (
            method === "plugin.db.batch" ||
            method === "plugin.db.execute" ||
            method === "plugin.db.query" ||
            method === "plugin.db.tables" ||
            method === "plugin.db.table_digest"
          ) {
            if (params.pluginToken !== state.activeToken) {
              reply = { error: { code: -32001, message: "invalid or rotated plugin credential" } };
            } else if (method === "plugin.db.table_digest") {
              const table = String(params.table ?? "");
              const cols = Array.isArray(params.columns) ? (params.columns as string[]) : [];
              const stats = computeSqliteTableDigestForTest(db, table, cols);
              reply = { result: stats };
            } else if (method === "plugin.db.batch") {
              const mode = String(params.mode ?? "normal");
              if (mode === "migration") {
                state.migrationBatchCalls += 1;
                if (enforceMigrationHook && !state.inMigrationHook) {
                  reply = {
                    error: {
                      code: -32001,
                      message:
                        "plugin 'gateway' requested migration batch mode outside active onEnable/onUpgrade hook",
                    },
                  };
                  throw Object.assign(new Error("__already_replied__"), { __handled: true });
                }
              }
              const stmts = params.statements as Array<{ sql: string; params?: unknown[] }>;
              const changes: number[] = [];
              db.exec("BEGIN IMMEDIATE");
              try {
                for (const s of stmts) {
                  const res = db.prepare(s.sql).run(...((s.params ?? []) as never[]));
                  changes.push(Number(res.changes ?? 0));
                }
                db.exec("COMMIT");
              } catch (batchErr) {
                db.exec("ROLLBACK");
                throw batchErr;
              }
              reply = {
                result: {
                  totalChanges: changes.reduce((a, b) => a + b, 0),
                  statementChanges: changes,
                  elapsedMs: 1,
                },
              };
            } else if (method === "plugin.db.execute") {
              const res = db
                .prepare(String(params.sql))
                .run(...((params.params ?? []) as never[]));
              const ch = Number(res.changes ?? 0);
              reply = { result: { totalChanges: ch, statementChanges: [ch], elapsedMs: 1 } };
            } else if (method === "plugin.db.query") {
              const stmt = db.prepare(String(params.sql));
              const rawRows = stmt.all(...((params.params ?? []) as never[])) as Array<
                Record<string, unknown>
              >;
              const columns = rawRows.length > 0 ? Object.keys(rawRows[0]!) : [];
              const rows = rawRows.map((r) => columns.map((c) => r[c]));
              reply = { result: { columns, rows, truncated: false } };
            } else {
              reply = { result: { tables: [] } };
            }
          } else {
            reply = { error: { code: -32601, message: "method not found" } };
          }
        } catch (err) {
          if (!(err && typeof err === "object" && "__handled" in err)) {
            reply = { error: { code: -32000, message: err instanceof Error ? err.message : String(err) } };
          }
        }

        const respBuf = Buffer.from(
          JSON.stringify({ version: 1, requestId: req.requestId, ...reply! }),
          "utf8",
        );
        const frame = Buffer.alloc(4 + respBuf.length);
        frame.writeUInt32BE(respBuf.length, 0);
        respBuf.copy(frame, 4);
        socket.end(frame);
      }
    });
  });

  await new Promise<void>((resolve) => server.listen(sockPath, resolve));
  writeFileSync(
    path.join(dir, "daemon-ipc-endpoint.json"),
    JSON.stringify({ version: 1, path: sockPath, token: "ipc-test-token" }),
    { mode: 0o600 },
  );

  return {
    nexusHome: dir,
    db,
    state,
    close: async () => {
      await new Promise<void>((resolve) => server.close(() => resolve()));
      db.close();
      rmSync(dir, { recursive: true, force: true });
    },
  };
}

describe("PluginDbClientAdapter over daemon plugin.db.* IPC", () => {
  const closers: Array<() => Promise<void>> = [];
  afterEach(async () => {
    while (closers.length > 0) await closers.pop()!();
  });

  it("executes cut-over im/, transport/, peer/, and notifications domains over plugin.db.* IPC with atomic rollback and runtime_id!=session_id parity", async () => {
    const mock = await startTransactionalPluginDbDaemon({
      initialToken: "nx_plg_gateway_adapter_test",
    });
    closers.push(mock.close);

    // Bootstrap all 43 declared gateway_* tables + read-only shared view fixtures in nexus.db.
    for (const sql of GATEWAY_DURABLE_SCHEMA_STATEMENTS) mock.db.exec(sql);
    for (const sql of GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS) mock.db.exec(sql);
    mock.db.exec(`
      CREATE TABLE core_shared_thread_messages_v1 (
        message_id TEXT PRIMARY KEY, kind TEXT, from_name TEXT, from_agent_id TEXT,
        to_name TEXT, to_agent_id TEXT, thread_id TEXT, topic TEXT,
        summary TEXT, body TEXT, provenance_json TEXT, created_at BIGINT,
        metadata_json TEXT, mention_json TEXT, project TEXT
      );
      CREATE TABLE core_shared_threads_v1 (
        thread_id TEXT PRIMARY KEY, name TEXT, project TEXT,
        archived_at BIGINT, created_at BIGINT, updated_at BIGINT
      );
      CREATE TABLE identities_directory_v1 (
        agent_id TEXT PRIMARY KEY, name TEXT, tier TEXT, status TEXT,
        active_session_id TEXT, updated_at BIGINT
      );
      CREATE TABLE identities_metadata_v1 (
        agent_id TEXT PRIMARY KEY, metadata_json TEXT, revision BIGINT, updated_at BIGINT
      );
      CREATE TABLE core_shared_runtime_status_v1 (
        runtime_id TEXT PRIMARY KEY, session_id TEXT, agent_id TEXT, harness TEXT,
        mode TEXT, backend TEXT, status TEXT, started_at BIGINT, updated_at BIGINT,
        account_ref TEXT, model_report_revision BIGINT, supervision_revision BIGINT
      );
      CREATE TABLE core_shared_sessions_v1 (
        session_id TEXT PRIMARY KEY, agent_id TEXT, project TEXT, name TEXT,
        harness TEXT, cwd TEXT, presence TEXT, active BIGINT,
        started_at BIGINT, stopped_at BIGINT
      );
      INSERT INTO identities_directory_v1 VALUES ('a_kernel', 'kernel', 'agent', 'online', 's_distinct_42', 2000);
      INSERT INTO identities_metadata_v1 VALUES ('a_kernel', '{"kind":"agent"}', 1, 2000);
      INSERT INTO core_shared_runtime_status_v1 VALUES ('rt_live_7', NULL, 'a_kernel', 'codex', 'pty', 'pty', 'online', 1000, 2000, NULL, 0, 0);
      INSERT INTO core_shared_sessions_v1 VALUES ('rt_live_7', 'a_kernel', 'default', 'kernel', 'codex', '/repo', 'online', 1, 1000, NULL);
    `);

    const pluginDb = new GatewayPluginDbClient({
      pluginToken: "nx_plg_gateway_adapter_test",
      nexusHome: mock.nexusHome,
    });
    const db = createPluginDbClientAdapter(pluginDb);

    // 1. Transport secrets + lane bindings + outbox lifecycle over plugin.db.* IPC.
    await setTransportSecret(db, "slack.bot", "xoxb-secret", 100);
    expect(await resolveTransportSecret(db, "slack.bot")).toBe("xoxb-secret");
    await bindLane(db, {
      provider: "slack",
      externalChatId: "C_ops",
      laneKind: "thread",
      laneName: "ops",
    });
    expect(
      await enqueueObligationsForMessage(db, {
        messageId: "m_ops_1",
        kind: "thread",
        toName: "ops",
        body: "hello ops",
        createdAt: 500,
      }),
    ).toBe(1);
    const pending = await listPendingObligations(db, "slack", 10);
    expect(pending).toHaveLength(1);
    expect(await settleObligation(db, pending[0]!.obligationId, "ts-1", 600)).toBe(true);
    expect(await listPendingObligations(db, "slack", 10)).toHaveLength(0);

    // 2. IM accounts + rooms atomic batch + conflict rollback over plugin.db.batch.
    await createImAccount(db, {
      accountId: "acct_1",
      adapter: "slack",
      provider: "slack",
      workspace: "W1",
      agentId: "a_kernel",
      agentName: "kernel",
      mode: "personal",
    }, 1000);
    expect((await getImAccount(db, "acct_1"))?.workspace).toBe("W1");
    await mapImRoom(db, {
      provider: "slack",
      roomId: "C_mapped",
      threadName: "design",
      createdBy: "owner",
    }, 1000);
    expect((await getImRoom(db, "slack", "C_mapped"))?.threadName).toBe("design");

    // Trigger simulates concurrent conflicting lane write inside batch -> atomic ROLLBACK leaves 0 rows.
    mock.db.exec(`CREATE TRIGGER adapter_race AFTER INSERT ON gateway_im_rooms BEGIN
      INSERT OR REPLACE INTO gateway_transport_lane_bindings VALUES (NEW.provider, NEW.room_id, 'dm', 'x_other', 1, '');
    END`);
    try {
      await expect(
        mapImRoom(db, {
          provider: "slack",
          roomId: "C_race",
          threadName: "ops",
          createdBy: "owner",
        }),
      ).rejects.toThrow();
      expect(await getImRoom(db, "slack", "C_race")).toBeUndefined();
    } finally {
      mock.db.exec("DROP TRIGGER IF EXISTS adapter_race");
    }

    // 3. Peer links + collectLocalAgentSnapshots preserving distinct runtime_id != session_id.
    await insertPeerLink(db, {
      node: "milan",
      url: "wss://milan.example/peer",
      direction: "outbound",
      approvalState: "approved",
      mode: "talk",
      token: "peer-token-123456",
      now: 1000,
    });
    expect((await getPeerLink(db, "milan"))?.mode).toBe("talk");

    const snapshots = await collectLocalAgentSnapshots(db);
    expect(snapshots).toHaveLength(1);
    expect(snapshots[0]).toMatchObject({
      agentId: "a_kernel",
      name: "kernel",
      runtimeId: "rt_live_7",
      sessionId: "s_distinct_42",
      cwd: "/repo",
    });

    // 4. Notifications repository over plugin.db.* IPC.
    expect(
      await insertNotification(db, {
        notificationId: "n_ipc_1",
        messageId: "m_ops_1",
        source: "bus",
        target: { kind: "agent", agentId: "a_kernel" },
        body: "done",
        createdAt: 2000,
      }),
    ).toBe("inserted");
    expect((await getNotification(db, "n_ipc_1"))?.body).toBe("done");

    // 5. Hook verdicts & hot-cache cursors/gaps over plugin.db.* IPC with race-free,
    //    post-14d-sweep monotonic sequence allocation (never reuses deleted IDs).
    const verdictRepo = new GatewayHookVerdictRepo(db);
    const concurrentVerdicts = await Promise.all(
      [1, 2, 3, 4].map((seq) =>
        verdictRepo.recordVerdict({
          laneKey: '["agent","session"]',
          seq,
          invocationId: `inv_${seq}`,
          hookId: "hook_ipc",
          verdict: "allow",
          reason: null,
          timedOut: false,
          durationMs: 2,
          rawSha256: sha256Hex(`raw_${seq}`),
          modifiedSha256: null,
          diffSummary: null,
          createdMs: 2000 + seq,
        }),
      ),
    );
    expect(concurrentVerdicts.map((v) => v.id).sort((a, b) => a - b)).toEqual([1, 2, 3, 4]);
    // Simulate a 14d sweep deleting all verdict rows: next allocated ID MUST be 5, never 1.
    await db.execute("DELETE FROM gateway_hook_verdicts");
    const afterSweep = await verdictRepo.recordVerdict({
      laneKey: '["agent","session"]',
      seq: 5,
      invocationId: "inv_5",
      hookId: "hook_ipc",
      verdict: "block",
      reason: "policy_blocked",
      timedOut: false,
      durationMs: 1,
      rawSha256: sha256Hex("raw_5"),
      modifiedSha256: null,
      diffSummary: null,
      createdMs: 3000,
    });
    expect(afterSweep.id).toBe(5);

    const cursorRepo = new GatewayHotCacheCursorRepo(db);
    await cursorRepo.upsertCursor({
      consumerId: "recorder",
      epoch: "ep_1",
      chunkId: "chunk_1",
      lastSeq: 12,
      updatedMs: 4000,
    });
    expect(await cursorRepo.getCursor("recorder")).toMatchObject({ lastSeq: 12 });
    const g1 = await cursorRepo.recordGap({
      consumerId: "recorder",
      fromSeq: 13,
      toSeq: 15,
      missedCount: 3,
      fromMs: 4001,
      toMs: 4005,
      reason: "rolled_off",
    });
    await db.execute("DELETE FROM gateway_hotcache_gaps");
    const g2 = await cursorRepo.recordGap({
      consumerId: "recorder",
      fromSeq: 16,
      toSeq: 18,
      missedCount: 3,
      fromMs: 4010,
      toMs: 4015,
      reason: "rolled_off",
    });
    expect(g1.id).toBe(1);
    expect(g2.id).toBe(2);
  });

  it("runs on-enable migration + .70 paired-phone import without resurrection, and boots getGatewayStore without mode=migration or NEXUS_PLUGIN_DB_TOKEN env", async () => {
    // Seed an isolated legacy `.70` SQLite database with confirmed & pending paired phones,
    // remote access policy, credentials, and audit rows.
    const legacyDir = mkdtempSync(path.join(os.tmpdir(), "gw-legacy70-"));
    const legacyFile = path.join(legacyDir, "legacy-store.sqlite");
    const legacyDb = new DatabaseSync(legacyFile);
    legacyDb.exec(`
      CREATE TABLE projection_cursors (
        source TEXT PRIMARY KEY, daemon_epoch TEXT NOT NULL,
        through_seq INTEGER NOT NULL, updated_at INTEGER NOT NULL
      );
      INSERT INTO projection_cursors VALUES ('daemon', 'epoch70', 12345, 67890);
      CREATE TABLE owner_devices (
        device_id TEXT PRIMARY KEY, label TEXT NOT NULL, device_kind TEXT NOT NULL,
        auth_kind TEXT NOT NULL, public_key_spki_b64 TEXT NOT NULL, credential_id TEXT,
        key_epoch INTEGER NOT NULL, role TEXT NOT NULL DEFAULT 'device', owner_name TEXT,
        status TEXT NOT NULL, grant_revision INTEGER NOT NULL DEFAULT 1,
        resources_json TEXT NOT NULL DEFAULT '{}', operate_expires_at INTEGER,
        core_sync_pending INTEGER NOT NULL DEFAULT 0,
        last_synced_grant_revision INTEGER NOT NULL DEFAULT 0,
        created_at INTEGER NOT NULL, approved_at INTEGER NOT NULL,
        last_seen_at INTEGER, revoked_at INTEGER, revoked_reason TEXT
      );
      CREATE TABLE device_grants (
        device_id TEXT NOT NULL, scope TEXT NOT NULL, granted_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL, PRIMARY KEY (device_id, scope)
      );
      CREATE TABLE device_sessions (
        session_id TEXT PRIMARY KEY, token_hash TEXT NOT NULL UNIQUE, device_id TEXT NOT NULL,
        key_epoch INTEGER NOT NULL, policy_revision INTEGER NOT NULL, expires_at INTEGER NOT NULL,
        revoked_at INTEGER, created_at INTEGER NOT NULL, last_seen_at INTEGER, last_activity_at INTEGER
      );
      CREATE TABLE remote_access_policy (
        id INTEGER PRIMARY KEY, enabled INTEGER NOT NULL, carrier_mode TEXT NOT NULL,
        public_url TEXT, relay_url TEXT, relay_consent_at INTEGER, relay_consent_host TEXT,
        policy_revision INTEGER NOT NULL, core_sync_pending INTEGER NOT NULL DEFAULT 0,
        last_synced_policy_revision INTEGER NOT NULL DEFAULT 0, updated_at INTEGER NOT NULL
      );
      CREATE TABLE access_audit (
        id INTEGER PRIMARY KEY AUTOINCREMENT, occurred_at INTEGER NOT NULL, event_type TEXT NOT NULL,
        actor_kind TEXT NOT NULL, actor_id TEXT, device_id TEXT, target_scope TEXT,
        outcome TEXT NOT NULL, reason TEXT
      );
      INSERT INTO owner_devices
        (device_id, label, device_kind, auth_kind, public_key_spki_b64, key_epoch, role, status, grant_revision, core_sync_pending, last_synced_grant_revision, created_at, approved_at)
      VALUES
        ('dev_phone_70', 'Owner Pixel', 'phone', 'ed25519', 'pk_phone_1', 1, 'device', 'active', 2, 0, 0, 1000, 1001),
        ('dev_pending_70', 'Pending Phone', 'phone', 'ed25519', 'pk_phone_2', 1, 'device', 'active', 1, 1, 0, 1002, 1003);
      INSERT INTO device_grants (device_id, scope, granted_at, updated_at)
      VALUES ('dev_phone_70', 'read', 1001, 1001), ('dev_phone_70', 'message', 1001, 1001);
      INSERT INTO device_sessions
        (session_id, token_hash, device_id, key_epoch, policy_revision, expires_at, created_at)
      VALUES ('dsess_70', 'hash_70', 'dev_phone_70', 1, 3, 9999999999999, 1005);
      INSERT INTO remote_access_policy
        (id, enabled, carrier_mode, policy_revision, core_sync_pending, last_synced_policy_revision, updated_at)
      VALUES (1, 1, 'relay', 3, 0, 0, 1005);
      INSERT INTO access_audit (occurred_at, event_type, actor_kind, device_id, outcome)
      VALUES (1001, 'enrollment.approved', 'local_admin', 'dev_phone_70', 'ok'),
             (1005, 'session.issued', 'remote_device', 'dev_phone_70', 'ok'),
             (1006, 'session.used', 'remote_device', 'dev_phone_70', 'ok');
    `);
    const legacyHashBefore = createHash("sha256").update(readFileSync(legacyFile)).digest("hex");

    const mock = await startTransactionalPluginDbDaemon({
      initialToken: "nx_plg_gateway_boot_1",
      enforceMigrationHook: true,
      legacyDb,
    });
    try {
      // 1. Daemon `on-enable` lifecycle hook runs with `inMigrationHook = true`.
      mock.state.inMigrationHook = true;
      const hookClient = new GatewayPluginDbClient({
        pluginToken: mock.state.activeToken,
        nexusHome: mock.nexusHome,
      });
      const firstRun = await runGatewayPluginLifecycleMigration(hookClient, {
        nexusHome: mock.nexusHome,
      });
      mock.state.inMigrationHook = false;
      expect(firstRun.schemaVersion).toBe(CURRENT_GATEWAY_SCHEMA_VERSION);
      expect(firstRun.legacyImport.imported).toBe(true);
      expect(firstRun.legacyImport.alreadyImported).toBe(false);
      expect(firstRun.legacyImport.rowsImported).toBeGreaterThanOrEqual(8);

      // Legacy `.70` file must remain completely untouched for `.71 -> .70` rollback.
      const legacyHashAfter = createHash("sha256").update(readFileSync(legacyFile)).digest("hex");
      expect(legacyHashAfter).toBe(legacyHashBefore);

      // 2. Normal packaged runtime boot: NO `NEXUS_PLUGIN_DB_TOKEN` in env, `inMigrationHook = false`.
      //    Must acquire token via `plugin.db.capability_token` and make ZERO `mode="migration"` calls!
      const migCallsBeforeBoot = mock.state.migrationBatchCalls;
      const customStreamPath = path.join(os.tmpdir(), "gw-custom-stream-check", "stream.db");
      const db = await getGatewayStore({
        NEXUS_HOME: mock.nexusHome,
        NEXUS_GATEWAY_DAEMON_PLUGIN_DB: "1",
        NEXUS_STREAM_DB_PATH: `file:${customStreamPath}`,
      });
      expect(mock.state.capabilityTokenCalls).toBe(1);
      expect(mock.state.migrationBatchCalls).toBe(migCallsBeforeBoot);
      expect(existsSync(path.join(mock.nexusHome, "gateway.db"))).toBe(false);
      expect(getPluginDbAdapterMetadata(db)?.stateDbPaths).toContain(path.resolve(customStreamPath));

      expect((await db.execute(
        "SELECT consumer_id, daemon_epoch, last_seq, updated_at FROM gateway_projection_cursors",
      )).rows).toMatchObject([
        { consumer_id: "daemon", daemon_epoch: "epoch70", last_seq: 12345, updated_at: 67890 },
      ]);
      // Verify confirmed `.70` paired phone normalized to `last_synced_grant_revision = 2`,
      // while genuinely pending phone remains `core_sync_pending = 1, last_synced_grant_revision = 0`.
      const devices = await db.execute(
        "SELECT device_id, core_sync_pending, last_synced_grant_revision FROM gateway_owner_devices ORDER BY device_id",
      );
      expect(devices.rows).toMatchObject([
        { device_id: "dev_pending_70", core_sync_pending: 1, last_synced_grant_revision: 0 },
        { device_id: "dev_phone_70", core_sync_pending: 0, last_synced_grant_revision: 2 },
      ]);
      const policy = await db.execute(
        "SELECT enabled, policy_revision, last_synced_policy_revision FROM gateway_remote_access_policy WHERE id = 1",
      );
      expect(policy.rows).toMatchObject([
        { enabled: 1, policy_revision: 3, last_synced_policy_revision: 3 },
      ]);

      // Numeric sequence high-water mark advanced past imported `access_audit` id=3 -> next is 4.
      expect(await allocateDurableSequenceId(db, "gateway_access_audit")).toBe(4);

      // 3. Delete a row in `.71`, then re-run `on-upgrade` (`inMigrationHook = true`).
      //    Durable marker (`legacy_gateway_db_import_v1`) MUST prevent resurrection!
      await db.execute({
        sql: "DELETE FROM gateway_owner_devices WHERE device_id = ?",
        args: ["dev_pending_70"],
      });
      mock.state.inMigrationHook = true;
      const secondRun = await runGatewayPluginLifecycleMigration(hookClient, {
        nexusHome: mock.nexusHome,
      });
      mock.state.inMigrationHook = false;
      expect(secondRun.legacyImport.alreadyImported).toBe(true);
      expect(secondRun.legacyImport.rowsImported).toBe(0);
      const afterRestartDevices = await db.execute(
        "SELECT device_id FROM gateway_owner_devices ORDER BY device_id",
      );
      expect(afterRestartDevices.rows).toMatchObject([{ device_id: "dev_phone_70" }]);
      const markerRow = await db.execute({
        sql: "SELECT name FROM gateway_id_sequences WHERE name = ?",
        args: [LEGACY_GATEWAY_IMPORT_MARKER],
      });
      expect(markerRow.rows).toHaveLength(1);

      // 4. Simulate daemon restart rotating boot-scoped token -> Gateway refreshes transparently.
      mock.state.activeToken = "nx_plg_gateway_boot_2";
      const mig = await db.execute({
        sql: "SELECT version, name FROM gateway_schema_migrations WHERE version = ?",
        args: [CURRENT_GATEWAY_SCHEMA_VERSION],
      });
      expect(mig.rows).toMatchObject([{ version: CURRENT_GATEWAY_SCHEMA_VERSION, name: CURRENT_GATEWAY_SCHEMA_NAME }]);
      expect(mock.state.capabilityTokenCalls).toBe(2);
    } finally {
      await closeGatewayStore();
      await mock.close();
      legacyDb.close();
      rmSync(legacyDir, { recursive: true, force: true });
    }
  });

  it("ignores legacy default NEXUS_GATEWAY_DB env when daemon IPC is present (10-nexus-gateway-env.conf)", () => {
    const dir = mkdtempSync(path.join(os.tmpdir(), "nexus-legacy-env-guard-"));
    try {
      writeFileSync(
        path.join(dir, "daemon-ipc-endpoint.json"),
        JSON.stringify({ path: path.join(dir, "daemon.sock") }),
      );
      expect(isLegacyDefaultGatewayDbEnv(`file:${path.join(dir, "gateway.db")}`, dir)).toBe(true);
      expect(
        isLegacyDefaultGatewayDbEnv(`file:${path.join(dir, "gateway", "gateway.db")}`, dir),
      ).toBe(true);
      expect(isLegacyDefaultGatewayDbEnv(`file:${path.join(dir, "custom.db")}`, dir)).toBe(false);

      // Simulate packaged systemd runtime (non-VITEST) with legacy 10-nexus-gateway-env.conf drop-in.
      expect(
        shouldUseDaemonPluginDb({
          NEXUS_HOME: dir,
          NEXUS_GATEWAY_DB: `file:${path.join(dir, "gateway.db")}`,
        }),
      ).toBe(true);

      // Explicit non-default SQLite path still works for isolated tools/tests.
      expect(
        shouldUseDaemonPluginDb({
          NEXUS_HOME: dir,
          NEXUS_GATEWAY_DB: `file:${path.join(dir, "custom-isolated.db")}`,
        }),
      ).toBe(false);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("resumes cleanly from partial .70 import (200 pre-imported notifications) and verifies counts + digests", async () => {
    const legacyDir = mkdtempSync(path.join(os.tmpdir(), "nexus-legacy-resume-"));
    const legacyDb = new DatabaseSync(path.join(legacyDir, "legacy.db"));
    legacyDb.exec(`
      CREATE TABLE notifications (
        notification_id TEXT PRIMARY KEY,
        message_id TEXT NOT NULL,
        source TEXT NOT NULL,
        target_json TEXT NOT NULL,
        summary TEXT,
        body TEXT NOT NULL,
        created_at INTEGER NOT NULL
      );
      CREATE TABLE access_audit (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        occurred_at INTEGER NOT NULL,
        event_type TEXT NOT NULL,
        actor_kind TEXT NOT NULL,
        actor_id TEXT,
        device_id TEXT,
        target_scope TEXT,
        outcome TEXT NOT NULL,
        reason TEXT
      );
      CREATE TABLE rest_bearer_token (
        token_id TEXT PRIMARY KEY,
        family_id TEXT NOT NULL,
        actor_name TEXT NOT NULL,
        actor_project TEXT NOT NULL,
        actor_kind TEXT NOT NULL,
        actor_tier TEXT NOT NULL,
        scopes_json TEXT NOT NULL,
        access_hash TEXT NOT NULL,
        refresh_hash TEXT NOT NULL,
        expires_at INTEGER NOT NULL,
        refresh_expires_at INTEGER NOT NULL,
        revoked_at INTEGER,
        last_used_at INTEGER,
        created_at INTEGER NOT NULL,
        actor_session_id TEXT,
        actor_agent_id TEXT,
        actor_runtime_id TEXT,
        actor_client_key TEXT
      );
    `);
    const insNotif = legacyDb.prepare(
      "INSERT INTO notifications (notification_id, message_id, source, target_json, summary, body, created_at) VALUES (?, ?, 'sys', '{\"verb\":\"dm\",\"name\":\"owner\"}', ?, ?, ?)",
    );
    for (let i = 1; i <= 750; i += 1) {
      const padded = String(i).padStart(4, "0");
      insNotif.run(`n_${padded}`, `m_${padded}`, `summary #${i}`, `notification payload #${i}`, 1000 + i);
    }
    const insAudit = legacyDb.prepare(
      "INSERT INTO access_audit (id, occurred_at, event_type, actor_kind, actor_id, outcome, reason) VALUES (?, ?, 'device_auth', 'local.human', 'p_owner', 'allow', 'ok')",
    );
    for (let i = 1; i <= 12; i += 1) {
      insAudit.run(i, 2000 + i);
    }
    legacyDb
      .prepare(
        `INSERT INTO rest_bearer_token (
          token_id, family_id, actor_name, actor_project, actor_kind, actor_tier, scopes_json,
          access_hash, refresh_hash, expires_at, refresh_expires_at, created_at
        ) VALUES ('tok_lens_1', 'fam_1', 'Owner', 'default', 'local.human', 'admin', '["admin:*"]',
          'ah_1', 'rh_1', 9999999999999, 9999999999999, 1000)`,
      )
      .run();

    const mock = await startTransactionalPluginDbDaemon({ legacyDb, enforceMigrationHook: true });
    try {
      const hookClient = new GatewayPluginDbClient({
        pluginToken: mock.state.activeToken,
        nexusHome: mock.nexusHome,
      });

      // Seed partial state mimicking the live 14:02 failure: schema applied + first 200 notifications
      // imported, NO cursor and NO legacy_gateway_db_import_v1 marker.
      mock.state.inMigrationHook = true;
      await runGatewayPluginLifecycleMigration(hookClient, { nexusHome: mock.nexusHome });
      mock.db.exec("DELETE FROM gateway_notifications WHERE created_at > 1200");
      mock.db.exec("DELETE FROM gateway_rest_bearer_token");
      mock.db.exec("DELETE FROM gateway_id_sequences");

      // Resume migration: must skip 1..200 idempotently, import 201..750 + rest_bearer_token,
      // verify exact counts AND SHA-256 digests, and stamp legacy_gateway_db_import_v1.
      const resumed = await runGatewayPluginLifecycleMigration(hookClient, {
        nexusHome: mock.nexusHome,
      });
      mock.state.inMigrationHook = false;

      expect(resumed.legacyImport.alreadyImported).toBe(false);
      const notifVerification = resumed.legacyImport.verifications.find(
        (v) => v.legacyTable === "notifications",
      );
      expect(notifVerification).toBeDefined();
      expect(notifVerification!.sourceRows).toBe(750);
      expect(notifVerification!.targetRows).toBe(750);
      expect(notifVerification!.digestVerified).toBe(true);
      expect(notifVerification!.sourceDigest).toBe(notifVerification!.targetDigest);

      const tokCount = mock.db
        .prepare("SELECT COUNT(*) AS n FROM gateway_rest_bearer_token")
        .get() as { n: number };
      expect(tokCount.n).toBe(1);

      // Numeric sequence high-water mark must advance to MAX(id) = 12 even when rows existed pre-resume.
      const maxSeq = mock.db
        .prepare("SELECT next_id FROM gateway_id_sequences WHERE name = 'gateway_access_audit'")
        .get() as { next_id: number };
      expect(maxSeq.next_id).toBe(12);

      // Temporary cursor keys must be cleaned up once marker is stamped.
      const strayCursors = mock.db
        .prepare("SELECT COUNT(*) AS n FROM gateway_id_sequences WHERE name LIKE 'legacy_import_cursor:%'")
        .get() as { n: number };
      expect(strayCursors.n).toBe(0);
    } finally {
      await mock.close();
      legacyDb.close();
      rmSync(legacyDir, { recursive: true, force: true });
    }
  }, 30_000);

  it("gates Gateway HTTP serving with migrating state (never 500s) and auto-retries until completed.gateway is ready", async () => {
    let probeCalls = 0;
    let retryCalls = 0;
    let readyMode = false;

    const server = await createMigrationAwareHeadlessGatewayServer({
      retryIntervalMs: 50,
      probe: async () => {
        probeCalls += 1;
        if (readyMode) {
          return {
            status: "ready",
            pluginId: "gateway",
            pluginToken: "nx_plg_ready",
            migrationCompleted: true,
          };
        }
        return {
          status: "failed",
          pluginId: "gateway",
          migrationCompleted: false,
          reason: "simulated prior budget failure",
        };
      },
      retryMigration: async () => {
        retryCalls += 1;
        if (retryCalls >= 2) {
          readyMode = true;
          return { ok: true };
        }
        return { ok: false, error: "still working" };
      },
      createFullServer: async (existingServer) => {
        existingServer.on("request", (_req, res) => {
          res.writeHead(200, { "content-type": "application/json" });
          res.end(JSON.stringify({ status: "ok", ready: true }));
        });
        return {
          async shutdown() {
            if (existingServer.listening) {
              await new Promise<void>((resolve) => existingServer.close(() => resolve()));
            }
          },
        };
      },
    });

    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const addr = server.address();
    if (!addr || typeof addr === "string") throw new Error("failed to bind migrating test server");
    const base = `http://127.0.0.1:${addr.port}`;

    try {
      const healthBefore = await fetch(`${base}/api/v1/health`);
      expect(healthBefore.status).toBe(200);
      const healthBody = (await healthBefore.json()) as { status: string; migrating?: boolean };
      expect(["migrating", "ok"]).toContain(healthBody.status);

      if (healthBody.status === "migrating") {
        const apiBefore = await fetch(`${base}/api/v1/members`);
        expect(apiBefore.status).toBe(503);
        const apiBody = (await apiBefore.json()) as { error?: { code?: string } };
        expect(apiBody.error?.code).toBe("gateway_migrating");
      }

      const deadline = Date.now() + 3_000;
      let transitioned = false;
      while (Date.now() < deadline) {
        const res = await fetch(`${base}/api/v1/members`);
        if (res.status === 200) {
          const body = (await res.json()) as { ready?: boolean };
          if (body.ready === true) {
            transitioned = true;
            break;
          }
        }
        await new Promise((r) => setTimeout(r, 40));
      }
      expect(transitioned).toBe(true);
      expect(retryCalls).toBeGreaterThanOrEqual(2);
      expect(probeCalls).toBeGreaterThanOrEqual(3);
    } finally {
      await server.shutdown();
    }
  });

  it("waits for a late daemon without opening stream.db and keeps answering HTTP polls every 50ms during activation", async () => {
    let daemonUp = false;
    let activationEntered = false;
    const probeResults: string[] = [];

    const server = await createMigrationAwareHeadlessGatewayServer({
      retryIntervalMs: 50,
      probe: async () => {
        if (!daemonUp) {
          probeResults.push("migrating");
          return {
            status: "migrating",
            pluginId: "gateway",
            migrationCompleted: false,
            reason: "waiting for daemon IPC endpoint",
          };
        }
        probeResults.push("ready");
        return {
          status: "ready",
          pluginId: "gateway",
          pluginToken: "nx_plg_late_ready",
          migrationCompleted: true,
        };
      },
      createFullServer: async (existingServer) => {
        activationEntered = true;
        // Simulate async startup work (e.g., startHotCache / DB checks) before attaching full handlers.
        await new Promise((r) => setTimeout(r, 300));
        existingServer.removeAllListeners("request");
        existingServer.on("request", (_req, res) => {
          res.writeHead(200, { "content-type": "application/json" });
          res.end(JSON.stringify({ status: "ok", history: [] }));
        });
        return {
          async shutdown() {
            if (existingServer.listening) {
              await new Promise<void>((resolve) => existingServer.close(() => resolve()));
            }
          },
        };
      },
    });

    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const addr = server.address();
    if (!addr || typeof addr === "string") throw new Error("failed to bind test server");
    const base = `http://127.0.0.1:${addr.port}`;

    try {
      const seenStatuses: number[] = [];
      let timedOut = 0;
      let sawReady = false;
      const start = Date.now();
      const daemonTimer = setTimeout(() => {
        daemonUp = true;
      }, 250);
      try {
        while (Date.now() - start < 3_000 && !sawReady) {
          const ctrl = new AbortController();
          const timer = setTimeout(() => ctrl.abort(), 500);
          try {
            const res = await fetch(`${base}/api/v1/history`, { signal: ctrl.signal });
            seenStatuses.push(res.status);
            if (res.status === 200) {
              const body = (await res.json()) as { status?: string };
              if (body.status === "ok") {
                sawReady = true;
                break;
              }
            }
          } catch {
            timedOut += 1;
          } finally {
            clearTimeout(timer);
          }
          await new Promise((r) => setTimeout(r, 50));
        }
      } finally {
        clearTimeout(daemonTimer);
      }
      expect(activationEntered).toBe(true);
      expect(probeResults).toContain("migrating");
      expect(probeResults).toContain("ready");
      expect(timedOut).toBe(0);
      expect(seenStatuses).toContain(503);
      expect(sawReady).toBe(true);
    } finally {
      await server.shutdown();
    }
  });

  it("restores migrating HTTP and upgrade handlers synchronously on slow cleanup failure and during delayed ACP init", async () => {
    let failFirstAttach = true;
    let releaseSlowCleanup!: () => void;
    let cleanupEntered!: () => void;
    const cleanupStarted = new Promise<void>((r) => {
      cleanupEntered = r;
    });
    const cleanupGate = new Promise<void>((r) => {
      releaseSlowCleanup = r;
    });
    let acpDelayEntered!: () => void;
    let releaseAcpDelay!: () => void;
    const acpStarted = new Promise<void>((r) => {
      acpDelayEntered = r;
    });
    const acpGate = new Promise<void>((r) => {
      releaseAcpDelay = r;
    });

    let probeCount = 0;
    const okJson = async () =>
      new Response(JSON.stringify({ status: "ok" }), {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    const server = await createMigrationAwareHeadlessGatewayServer({
      retryIntervalMs: 50,
      probe: async () => {
        probeCount += 1;
        if (probeCount === 1) {
          return {
            status: "migrating",
            pluginId: "gateway",
            migrationCompleted: false,
            reason: "waiting for daemon IPC endpoint",
          };
        }
        return {
          status: "ready",
          pluginId: "gateway",
          pluginToken: "nx_plg_retry_ready",
          migrationCompleted: true,
        };
      },
      dispatchers: {
        aguiObserve: okJson,
        apiV1: okJson,
        networkMcp: okJson,
        webuiApi: okJson,
        acp: async () => {
          acpDelayEntered();
          await acpGate;
          return {
            authorize: async () => ({ ok: false as const, status: 403, message: "unused" }),
            open: async () => {
              throw new Error("unused");
            },
          };
        },
      },
      lifecycle: {
        startHotCache: async () => undefined,
        stopHotCache: async () => {
          if (!failFirstAttach) return;
          cleanupEntered();
          await cleanupGate;
        },
        startHooks: async () => undefined,
        stopHooks: async () => undefined,
        startProjection: async () => undefined,
        stopProjection: async () => undefined,
        attachRecording: () => {
          if (failFirstAttach) {
            throw new Error("simulated attachRecording failure");
          }
          return { stop: async () => undefined };
        },
      },
    });

    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const addr = server.address();
    if (!addr || typeof addr === "string") throw new Error("failed to bind test server");
    const base = `http://127.0.0.1:${addr.port}`;

    const rawUpgradeStatus = (port: number) =>
      new Promise<string>((resolve, reject) => {
        import("node:net").then(({ connect }) => {
          const sock = connect(port, "127.0.0.1");
          let buf = "";
          const timer = setTimeout(() => {
            sock.destroy();
            reject(new Error("upgrade timed out"));
          }, 500);
          sock.once("connect", () => {
            sock.write(
              "GET /api/v1/stream HTTP/1.1\r\nHost: 127.0.0.1\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n",
            );
          });
          sock.on("data", (chunk) => {
            buf += chunk.toString("utf8");
            if (buf.includes("\r\n")) {
              clearTimeout(timer);
              sock.destroy();
              resolve(buf.split("\r\n")[0] ?? "");
            }
          });
          sock.once("error", (err) => {
            clearTimeout(timer);
            reject(err);
          });
        }, reject);
      });

    try {
      // Wait until the first activation enters delayed dispatchers.acp(), and confirm WS upgrade
      // still receives 503 migrating instead of hanging.
      await acpStarted;
      expect(await rawUpgradeStatus(addr.port)).toContain("503");
      releaseAcpDelay();

      // Wait until attachRecording throws and stopHotCache stalls cleanup; HTTP polls must still
      // receive migrating responses immediately (never hanging behind cleanup).
      await cleanupStarted;
      const healthDuringCleanup = await fetch(`${base}/api/v1/health`, {
        signal: AbortSignal.timeout(500),
      });
      expect(healthDuringCleanup.status).toBe(200);
      expect((await healthDuringCleanup.json()) as { status?: string }).toMatchObject({
        status: "migrating",
      });
      expect(await rawUpgradeStatus(addr.port)).toContain("503");

      // Let cleanup finish and allow the next activation attempt to succeed.
      failFirstAttach = false;
      releaseSlowCleanup();

      const deadline = Date.now() + 3_000;
      let ok = false;
      while (Date.now() < deadline) {
        const res = await fetch(`${base}/api/v1/health`, {
          signal: AbortSignal.timeout(500),
        });
        if (res.status === 200) {
          const body = (await res.json()) as { status?: string; migrating?: boolean };
          if (body.status === "ok" && !body.migrating) {
            ok = true;
            break;
          }
        }
        await new Promise((r) => setTimeout(r, 40));
      }
      expect(ok).toBe(true);
    } finally {
      releaseAcpDelay();
      releaseSlowCleanup();
      await server.shutdown();
    }
  });

  it("imports .71-window gateway_* shadow tables (credentials, sessions, devices) from legacy gateway.db without clobbering .70 singletons or backfilling .71 devices", async () => {
    const legacyDir = mkdtempSync(path.join(os.tmpdir(), "gw-legacy-71window-"));
    const legacyPath = path.join(legacyDir, "gateway.db");
    const legacyDb = new DatabaseSync(legacyPath);
    legacyDb.exec(`
      CREATE TABLE credentials (
        credential_id TEXT PRIMARY KEY,
        principal_id TEXT NOT NULL,
        kind TEXT NOT NULL,
        secret_hash TEXT NOT NULL,
        scopes_json TEXT NOT NULL,
        expires_at INTEGER,
        revoked_at INTEGER,
        created_at INTEGER NOT NULL,
        last_used_at INTEGER,
        metadata_json TEXT
      );
      CREATE TABLE gateway_credentials (
        credential_id TEXT PRIMARY KEY,
        principal_id TEXT NOT NULL,
        kind TEXT NOT NULL,
        secret_hash TEXT NOT NULL,
        scopes_json TEXT NOT NULL,
        expires_at INTEGER,
        revoked_at INTEGER,
        created_at INTEGER NOT NULL,
        last_used_at INTEGER,
        metadata_json TEXT
      );
      CREATE TABLE durable_queue_meta (
        id INTEGER PRIMARY KEY,
        durable_epoch TEXT NOT NULL,
        durable_floor_seq INTEGER NOT NULL,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL
      );
      CREATE TABLE gateway_durable_queue_meta (
        id INTEGER PRIMARY KEY,
        durable_epoch TEXT NOT NULL,
        durable_floor_seq INTEGER NOT NULL,
        updated_at INTEGER NOT NULL
      );
      CREATE TABLE peer_relay_state (
        id INTEGER PRIMARY KEY,
        slot_id TEXT NOT NULL,
        relay_url TEXT,
        relay_source TEXT,
        created_at INTEGER NOT NULL
      );
      CREATE TABLE gateway_peer_relay_state (
        id INTEGER PRIMARY KEY,
        slot_id TEXT NOT NULL,
        relay_url TEXT,
        relay_source TEXT,
        created_at INTEGER NOT NULL
      );
      CREATE TABLE owner_devices (
        device_id TEXT PRIMARY KEY,
        label TEXT NOT NULL,
        device_kind TEXT NOT NULL,
        auth_kind TEXT NOT NULL,
        public_key_spki_b64 TEXT,
        credential_id TEXT,
        key_epoch INTEGER NOT NULL,
        role TEXT NOT NULL,
        owner_name TEXT NOT NULL,
        status TEXT NOT NULL,
        grant_revision INTEGER NOT NULL,
        resources_json TEXT NOT NULL,
        operate_expires_at INTEGER,
        core_sync_pending INTEGER NOT NULL,
        last_synced_grant_revision INTEGER NOT NULL,
        created_at INTEGER NOT NULL,
        approved_at INTEGER,
        last_seen_at INTEGER,
        revoked_at INTEGER,
        revoked_reason TEXT
      );
      CREATE TABLE gateway_owner_devices (
        device_id TEXT PRIMARY KEY,
        label TEXT NOT NULL,
        device_kind TEXT NOT NULL,
        auth_kind TEXT NOT NULL,
        public_key_spki_b64 TEXT,
        credential_id TEXT,
        key_epoch INTEGER NOT NULL,
        role TEXT NOT NULL,
        owner_name TEXT NOT NULL,
        status TEXT NOT NULL,
        grant_revision INTEGER NOT NULL,
        resources_json TEXT NOT NULL,
        operate_expires_at INTEGER,
        core_sync_pending INTEGER NOT NULL,
        last_synced_grant_revision INTEGER NOT NULL,
        created_at INTEGER NOT NULL,
        approved_at INTEGER,
        last_seen_at INTEGER,
        revoked_at INTEGER,
        revoked_reason TEXT
      );
      CREATE TABLE hook_pipeline_evaluations (
        evaluation_id TEXT PRIMARY KEY,
        message_id TEXT NOT NULL,
        event TEXT NOT NULL,
        registry_generation TEXT NOT NULL,
        original_message_json TEXT NOT NULL,
        state TEXT NOT NULL,
        started_at INTEGER NOT NULL,
        completed_at INTEGER,
        result_json TEXT
      );
      CREATE TABLE gateway_hook_pipeline_evaluations (
        evaluation_id TEXT PRIMARY KEY,
        message_id TEXT NOT NULL,
        event TEXT NOT NULL,
        registry_generation TEXT NOT NULL,
        original_message_json TEXT NOT NULL,
        state TEXT NOT NULL,
        started_at INTEGER NOT NULL,
        completed_at INTEGER,
        result_json TEXT
      );
    `);

    // 3 pre-cutover `.70` credentials + 2 `.71`-window LocalOperatorAuth bearer/refresh rows.
    for (let i = 1; i <= 3; i += 1) {
      legacyDb
        .prepare(
          `INSERT INTO credentials (credential_id, principal_id, kind, secret_hash, scopes_json, created_at, metadata_json)
           VALUES (?, 'local:default:local-operator', 'bearer', ?, '["admin:*"]', ?, '{}')`,
        )
        .run(`cred_70_${i}`, `hash_70_${i}`, 1000 + i);
    }
    legacyDb
      .prepare(
        `INSERT INTO gateway_credentials (credential_id, principal_id, kind, secret_hash, scopes_json, created_at, metadata_json)
         VALUES ('cred_71_bearer', 'local:default:local-operator', 'bearer', 'hash_71_bearer', '["admin:*"]', 2001, '{}')`,
      )
      .run();
    legacyDb
      .prepare(
        `INSERT INTO gateway_credentials (credential_id, principal_id, kind, secret_hash, scopes_json, created_at, metadata_json)
         VALUES ('cred_71_refresh', 'local:default:local-operator', 'refresh', 'hash_71_refresh', '["admin:*"]', 2002, '{}')`,
      )
      .run();

    // `.70` real singletons vs `.71` auto-seeded startup singletons.
    legacyDb
      .prepare(
        "INSERT INTO durable_queue_meta (id, durable_epoch, durable_floor_seq, created_at, updated_at) VALUES (1, 'epoch_70_real', 42, 1000, 1000)",
      )
      .run();
    legacyDb
      .prepare(
        "INSERT INTO gateway_durable_queue_meta (id, durable_epoch, durable_floor_seq, updated_at) VALUES (1, 'epoch_71_autoseed', 0, 2000)",
      )
      .run();
    legacyDb
      .prepare(
        "INSERT INTO peer_relay_state (id, slot_id, created_at) VALUES (1, 'slot_70_real', 1000)",
      )
      .run();
    legacyDb
      .prepare(
        "INSERT INTO gateway_peer_relay_state (id, slot_id, created_at) VALUES (1, 'slot_71_autoseed', 2000)",
      )
      .run();

    // `.70` confirmed phone (needs backfill to 1) vs `.71` phone (must keep original 0 untouched).
    legacyDb
      .prepare(
        `INSERT INTO owner_devices (
          device_id, label, device_kind, auth_kind, public_key_spki_b64, key_epoch, role, owner_name, status,
          grant_revision, resources_json, core_sync_pending, last_synced_grant_revision, created_at, approved_at
        ) VALUES ('dev_70', 'Old Phone', 'phone', 'ed25519', 'pk_spki_70', 1, 'owner', 'Owner', 'active', 1, '{}', 0, 0, 1000, 1000)`,
      )
      .run();
    legacyDb
      .prepare(
        `INSERT INTO gateway_owner_devices (
          device_id, label, device_kind, auth_kind, public_key_spki_b64, key_epoch, role, owner_name, status,
          grant_revision, resources_json, core_sync_pending, last_synced_grant_revision, created_at, approved_at
        ) VALUES ('dev_71', 'New Phone', 'phone', 'ed25519', 'pk_spki_71', 1, 'owner', 'Owner', 'active', 2, '{}', 0, 0, 2000, 2000)`,
      )
      .run();

    // Overlapping hook evaluation (same PK in both tables) + one new `.71`-window evaluation.
    legacyDb
      .prepare(
        `INSERT INTO hook_pipeline_evaluations
          (evaluation_id, message_id, event, registry_generation, original_message_json, state, started_at)
         VALUES ('ev_shared', 'm_1', 'before_send', '1', '{}', 'completed', 1000)`,
      )
      .run();
    legacyDb
      .prepare(
        `INSERT INTO gateway_hook_pipeline_evaluations
          (evaluation_id, message_id, event, registry_generation, original_message_json, state, started_at)
         VALUES ('ev_shared', 'm_1', 'before_send', '1', '{}', 'completed', 1000)`,
      )
      .run();
    legacyDb
      .prepare(
        `INSERT INTO gateway_hook_pipeline_evaluations
          (evaluation_id, message_id, event, registry_generation, original_message_json, state, started_at)
         VALUES ('ev_71_only', 'm_2', 'before_send', '1', '{}', 'completed', 2000)`,
      )
      .run();

    const mock = await startTransactionalPluginDbDaemon({ legacyDb, enforceMigrationHook: true });
    try {
      const hookClient = new GatewayPluginDbClient({
        pluginToken: mock.state.activeToken,
        nexusHome: mock.nexusHome,
      });

      // Seed partial `.71` state: schema applied + only the 3 legacy `.70` credentials imported,
      // NO completion marker (matching live Owner DB before 8.3.71.1).
      mock.state.inMigrationHook = true;
      await runGatewayPluginLifecycleMigration(hookClient, { nexusHome: mock.nexusHome });
      mock.db.exec("DELETE FROM gateway_credentials WHERE credential_id LIKE 'cred_71_%'");
      mock.db.exec("DELETE FROM gateway_id_sequences");

      const resumed = await runGatewayPluginLifecycleMigration(hookClient, {
        nexusHome: mock.nexusHome,
      });
      mock.state.inMigrationHook = false;

      // All 5 credentials (3 legacy + 2 `.71`-window bearers) must exist & verify combined digest.
      const credRows = mock.db
        .prepare("SELECT credential_id FROM gateway_credentials ORDER BY credential_id ASC")
        .all() as Array<{ credential_id: string }>;
      expect(credRows.map((r) => r.credential_id)).toEqual([
        "cred_70_1",
        "cred_70_2",
        "cred_70_3",
        "cred_71_bearer",
        "cred_71_refresh",
      ]);

      const credVer = resumed.legacyImport.verifications.find(
        (v) => v.legacyTable === "credentials",
      );
      expect(credVer).toBeDefined();
      expect(credVer!.sourceRows).toBe(3);
      expect(credVer!.prefixedShadowRows).toBe(2);
      expect(credVer!.targetRows).toBe(5);
      expect(credVer!.digestVerified).toBe(true);
      expect(
        addMultisetDigests(credVer!.sourceDigest!, credVer!.prefixedShadowDigest!),
      ).toBe(credVer!.targetDigest);

      // `.70` real singletons must survive untouched (never overwritten by `.71` auto-seeds).
      const dqm = mock.db
        .prepare("SELECT durable_epoch, durable_floor_seq FROM gateway_durable_queue_meta WHERE id = 1")
        .get() as { durable_epoch: string; durable_floor_seq: number };
      expect(dqm).toEqual({ durable_epoch: "epoch_70_real", durable_floor_seq: 42 });

      const prs = mock.db
        .prepare("SELECT slot_id FROM gateway_peer_relay_state WHERE id = 1")
        .get() as { slot_id: string };
      expect(prs.slot_id).toBe("slot_70_real");

      // `.70` phone got backfilled to 1; `.71`-window phone kept its original 0 untouched.
      const devs = mock.db
        .prepare("SELECT device_id, last_synced_grant_revision FROM gateway_owner_devices ORDER BY device_id ASC")
        .all() as Array<{ device_id: string; last_synced_grant_revision: number }>;
      expect(devs).toEqual([
        { device_id: "dev_70", last_synced_grant_revision: 1 },
        { device_id: "dev_71", last_synced_grant_revision: 0 },
      ]);

      // Overlapping + new `.71`-window hook evaluations merged cleanly without dupes.
      const evals = mock.db
        .prepare("SELECT evaluation_id FROM gateway_hook_pipeline_evaluations ORDER BY evaluation_id ASC")
        .all() as Array<{ evaluation_id: string }>;
      expect(evals.map((r) => r.evaluation_id)).toEqual(["ev_71_only", "ev_shared"]);
    } finally {
      await mock.close();
      legacyDb.close();
      rmSync(legacyDir, { recursive: true, force: true });
    }
  }, 30_000);

  it("applies additive ALTER TABLE gateway_ingress ADD COLUMN caller_principal_id, backfills legacy rows without resurrecting deleted rows, and enforces strict boot schema parity", async () => {
    const legacyDir = mkdtempSync(path.join(os.tmpdir(), "gw-legacy-ingress-col-"));
    const legacyPath = path.join(legacyDir, "gateway.db");
    const legacyDb = new DatabaseSync(legacyPath);
    legacyDb.exec(`
      CREATE TABLE gateway_ingress (
        idempotency_key TEXT PRIMARY KEY,
        command_id TEXT,
        status TEXT NOT NULL,
        request_json TEXT NOT NULL,
        result_json TEXT,
        error_json TEXT,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL,
        caller_principal_id TEXT
      );
    `);
    legacyDb
      .prepare(
        `INSERT INTO gateway_ingress
          (idempotency_key, command_id, status, request_json, created_at, updated_at, caller_principal_id)
         VALUES ('k_keep', 'cmd_1', 'accepted', '{}', 1000, 1000, 'h_owner')`,
      )
      .run();
    legacyDb
      .prepare(
        `INSERT INTO gateway_ingress
          (idempotency_key, command_id, status, request_json, created_at, updated_at, caller_principal_id)
         VALUES ('k_deleted', 'cmd_2', 'accepted', '{}', 1001, 1001, 'h_deleted')`,
      )
      .run();

    const mock = await startTransactionalPluginDbDaemon({ legacyDb, enforceMigrationHook: true });
    try {
      const hookClient = new GatewayPluginDbClient({
        pluginToken: mock.state.activeToken,
        nexusHome: mock.nexusHome,
      });

      // Seed an existing 8.3.71.1 DB: full v13 schema, but recreate gateway_ingress with only
      // the 8 pre-v14 columns and stamp legacy_gateway_db_import_v1 as already complete.
      mock.state.inMigrationHook = true;
      await runGatewayPluginLifecycleMigration(hookClient, { nexusHome: mock.nexusHome });
      mock.db.exec(`
        DROP TABLE gateway_ingress;
        CREATE TABLE gateway_ingress (
          idempotency_key TEXT PRIMARY KEY,
          command_id TEXT,
          status TEXT NOT NULL,
          request_json TEXT NOT NULL,
          result_json TEXT,
          error_json TEXT,
          created_at BIGINT NOT NULL,
          updated_at BIGINT NOT NULL
        );
        INSERT INTO gateway_ingress (idempotency_key, command_id, status, request_json, created_at, updated_at)
        VALUES ('k_keep', 'cmd_1', 'accepted', '{}', 1000, 1000);
        DELETE FROM gateway_schema_migrations WHERE version >= 14;
        INSERT OR REPLACE INTO gateway_schema_migrations (version, name, applied_at) VALUES (13, 'im_messaging_core_v1', 1000);
        DELETE FROM gateway_id_sequences WHERE name = '${LEGACY_GATEWAY_INGRESS_CALLER_PRINCIPAL_MARKER}';
      `);

      // Boot-time schema parity check must fail loudly on the missing column before upgrade.
      await expect(
        verifyGatewayPluginDbSchemaColumns(hookClient, { nexusHome: mock.nexusHome }),
      ).rejects.toThrow(/gateway_ingress.*caller_principal_id/i);
      await expect(
        verifyGatewayPluginDbSchemaReady(hookClient, { nexusHome: mock.nexusHome }),
      ).rejects.toThrow(new RegExp(`expected version >= ${CURRENT_GATEWAY_SCHEMA_VERSION}`, "i"));

      // Run 0.3.1 on-upgrade lifecycle migration while enforcing that every schema probe uses
      // table-qualified `g."col" FROM <table> AS g WHERE 0 = 1` (immune to SQLite DQS_DML=1).
      const origQuery = hookClient.query.bind(hookClient);
      let qualifiedProbes = 0;
      const dqsSafeClient = Object.assign(Object.create(Object.getPrototypeOf(hookClient)), hookClient, {
        query: async (sql: string, params?: unknown[], opts?: unknown) => {
          if (/WHERE\s+0\s*=\s*1/i.test(sql)) {
            expect(sql).toMatch(/\bFROM\s+gateway_[a-z0-9_]+\s+AS\s+g\s+WHERE\s+0\s*=\s*1/i);
            expect(sql).not.toMatch(/SELECT\s+"[^"]+"/i);
            qualifiedProbes += 1;
          }
          return origQuery(sql, params as never, opts as never);
        },
      }) as GatewayPluginDbClient;
      const upgraded = await runGatewayPluginLifecycleMigration(dqsSafeClient, {
        nexusHome: mock.nexusHome,
      });
      mock.state.inMigrationHook = false;
      // 57 declared gateway_* tables (gateway_mcp_acl retired in Grants Slice 2a) + 1 additive probe.
      expect(qualifiedProbes).toBeGreaterThanOrEqual(58);

      expect(upgraded.schemaVersion).toBe(CURRENT_GATEWAY_SCHEMA_VERSION);
      expect(upgraded.legacyImport.alreadyImported).toBe(true);
      expect(upgraded.ingressCallerPrincipalBackfill.alreadyBackfilled).toBe(false);
      expect(upgraded.ingressCallerPrincipalBackfill.rowsUpdated).toBe(1);

      // Existing row received its caller_principal_id; deleted row was NOT resurrected.
      const rows = mock.db
        .prepare("SELECT idempotency_key, caller_principal_id FROM gateway_ingress ORDER BY idempotency_key")
        .all() as Array<{ idempotency_key: string; caller_principal_id: string | null }>;
      expect(rows).toEqual([{ idempotency_key: "k_keep", caller_principal_id: "h_owner" }]);

      // Boot schema check passes across all 57 declared gateway_* tables (fresh DB without retired
      // gateway_mcp_acl AND upgraded DB that still carries a leftover gateway_mcp_acl table).
      const ready = await verifyGatewayPluginDbSchemaReady(hookClient, { nexusHome: mock.nexusHome });
      expect(ready.schemaVersion).toBe(CURRENT_GATEWAY_SCHEMA_VERSION);
      mock.db.exec(`CREATE TABLE IF NOT EXISTS gateway_mcp_acl (id INTEGER PRIMARY KEY, revision INTEGER, doc_json TEXT, updated_at INTEGER, updated_by TEXT)`);
      const readyWithRetiredTable = await verifyGatewayPluginDbSchemaReady(hookClient, { nexusHome: mock.nexusHome });
      expect(readyWithRetiredTable.schemaVersion).toBe(CURRENT_GATEWAY_SCHEMA_VERSION);
      const adapter = createPluginDbClientAdapter(hookClient, { nexusHome: mock.nexusHome });
      const created = await beginIngress(adapter, {
        idempotencyKey: "k_live_write",
        commandId: "cmd_live",
        request: { hello: "world" },
        now: 2000,
        callerPrincipalId: "h_owner",
      });
      expect(created.created).toBe(true);
      expect(created.row.callerPrincipalId).toBe("h_owner");

      // Second run is a 0-row no-op.
      mock.state.inMigrationHook = true;
      const rerun = await runGatewayPluginLifecycleMigration(hookClient, {
        nexusHome: mock.nexusHome,
      });
      mock.state.inMigrationHook = false;
      expect(rerun.ingressCallerPrincipalBackfill.alreadyBackfilled).toBe(true);
    } finally {
      await mock.close();
      legacyDb.close();
      rmSync(legacyDir, { recursive: true, force: true });
    }
  }, 30_000);

  it("enforces static SQL column contract: all Gateway production INSERT/UPDATE columns against nexus.db gateway_* tables exist in declared DDL", () => {
    const expectedTables = parseExpectedGatewaySchemaTables();
    // 57 tables after Grants Slice 2a retired gateway_mcp_acl (b7e96dad0).
    expect(expectedTables.length).toBeGreaterThanOrEqual(57);
    const schema = new Map<string, Set<string>>();
    for (const t of expectedTables) {
      schema.set(t.table, new Set(t.columns));
    }

    const serverRoot = path.resolve(import.meta.dirname, "..");
    const files: string[] = [];
    const walk = (dir: string) => {
      for (const entry of readdirSync(dir, { withFileTypes: true })) {
        const full = path.join(dir, entry.name);
        if (entry.isDirectory()) {
          if (entry.name === "tests" || entry.name === "__tests__") continue;
          walk(full);
        } else if (
          (entry.name.endsWith(".ts") || entry.name.endsWith(".mjs")) &&
          !entry.name.includes(".test.") &&
          !entry.name.endsWith(".d.ts") &&
          !entry.name.endsWith(".d.mts")
        ) {
          files.push(full);
        }
      }
    };
    walk(serverRoot);

    const mismatches: string[] = [];
    for (const file of files) {
      const src = readFileSync(file, "utf8");
      for (const m of src.matchAll(/INSERT\s+(?:OR\s+\w+\s+)?INTO\s+(gateway_[a-z0-9_]+)\s*\(([^)]+)\)/gi)) {
        const tbl = m[1]!;
        const allowed = schema.get(tbl);
        if (!allowed) continue; // separate local SQLite files (hotcache, acp context, cutover fence)
        for (const rawCol of m[2]!.split(",")) {
          const col = rawCol.trim().replace(/^"|"$/g, "");
          if (col && !col.startsWith("$") && !allowed.has(col)) {
            mismatches.push(`${path.relative(serverRoot, file)} INSERT ${tbl}.${col}`);
          }
        }
      }
      for (const m of src.matchAll(/UPDATE\s+(gateway_[a-z0-9_]+)\s+SET\s+([\s\S]*?)(?:WHERE|`|'|"$)/gi)) {
        const tbl = m[1]!;
        const allowed = schema.get(tbl);
        if (!allowed) continue;
        for (const cm of m[2]!.matchAll(/(?:^|,)\s*"?([a-z_][a-z0-9_]*)"?\s*=/gi)) {
          const col = cm[1]!;
          if (!allowed.has(col)) {
            mismatches.push(`${path.relative(serverRoot, file)} UPDATE ${tbl}.${col}`);
          }
        }
      }
    }
    expect(mismatches).toEqual([]);
  });

  it("keeps bearer verification working when last_used_at touch hits 30ms write budget, preserves expiry/revocation 401s, and maps transient store errors to 503", async () => {
    const mock = await startTransactionalPluginDbDaemon({ enforceMigrationHook: true });
    try {
      const hookClient = new GatewayPluginDbClient({
        pluginToken: mock.state.activeToken,
        nexusHome: mock.nexusHome,
      });
      mock.state.inMigrationHook = true;
      await runGatewayPluginLifecycleMigration(hookClient, { nexusHome: mock.nexusHome });
      mock.state.inMigrationHook = false;

      const baseDb = createPluginDbClientAdapter(hookClient, { nexusHome: mock.nexusHome });
      const now = 1_797_839_000_000;
      const issued = await issueOperatorBearerToken(
        { name: "Owner", project: "default", scopes: ["admin:*"] },
        { db: baseDb, now: () => now },
      );

      // Simulate `plugin 'gateway' write interrupted after 30 ms budget` on UPDATE last_used_at.
      let touchAttempts = 0;
      const touchFailingDb = {
        ...baseDb,
        execute: async (stmt: string | { sql: string; args?: unknown }) => {
          const sql = typeof stmt === "string" ? stmt : stmt.sql;
          if (/UPDATE\s+gateway_credentials\s+SET\s+last_used_at/i.test(sql)) {
            touchAttempts += 1;
            throw new GatewayPluginDbError("timeout", "plugin 'gateway' write interrupted after 30 ms budget");
          }
          return baseDb.execute(stmt as Parameters<typeof baseDb.execute>[0]);
        },
      };

      const verified = await currentBearer(issued.accessToken, {
        db: touchFailingDb,
        now: () => now + 1000,
      });
      expect(touchAttempts).toBe(1);
      expect(verified).not.toBeNull();
      expect(verified!.name).toBe("Owner");

      // Expired bearer is still strictly rejected (null -> 401).
      const expired = await currentBearer(issued.accessToken, {
        db: baseDb,
        now: () => issued.expiresAt + 1000,
      });
      expect(expired).toBeNull();

      // Transient SELECT/store failure during resolveGatewayCaller must return 503, never 401.
      const selectFailingDb = {
        ...baseDb,
        execute: async () => {
          throw new GatewayPluginDbError("rate_limited", "global plugin write-lock budget exceeded");
        },
      };
      const transientRes = await resolveGatewayCaller(
        new Request("http://127.0.0.1:4100/api/v1/members", {
          headers: { authorization: `Bearer ${issued.accessToken}` },
        }),
        { db: async () => selectFailingDb, now: () => now + 1000 },
        { rejectInvalidExplicit: true, requireIdentity: true },
      );
      expect("rejection" in transientRes).toBe(true);
      if ("rejection" in transientRes) {
        expect(transientRes.rejection.status).toBe(503);
        const body = (await transientRes.rejection.json()) as { error?: { code?: string } };
        expect(body.error?.code).toBe("auth_store_unavailable");
      }

      // Invalid bearer on healthy DB still returns strict 401.
      const invalidRes = await resolveGatewayCaller(
        new Request("http://127.0.0.1:4100/api/v1/members", {
          headers: { authorization: "Bearer nx_invalid_token_value" },
        }),
        { db: async () => baseDb, now: () => now + 1000 },
        { rejectInvalidExplicit: true, requireIdentity: true },
      );
      expect("rejection" in invalidRes).toBe(true);
      if ("rejection" in invalidRes) {
        expect(invalidRes.rejection.status).toBe(401);
      }
    } finally {
      await mock.close();
    }
  });
});
