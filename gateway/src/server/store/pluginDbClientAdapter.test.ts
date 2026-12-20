import { existsSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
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
import { GatewayPluginDbClient } from "./pluginDbClient";
import { closeGatewayStore, getGatewayStore } from "./client";
import { createPluginDbClientAdapter } from "./pluginDbClientAdapter";

async function startTransactionalPluginDbDaemon(): Promise<{
  nexusHome: string;
  db: DatabaseSync;
  close: () => Promise<void>;
}> {
  const dir = mkdtempSync(path.join(os.tmpdir(), "gw-adapter-"));
  const sockPath = path.join(dir, "daemon-ipc.sock");
  const db = new DatabaseSync(":memory:");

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
          if (method === "plugin.db.batch") {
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
            reply = { error: { code: -32601, message: "method not found" } };
          }
        } catch (err) {
          reply = { error: { code: -32000, message: err instanceof Error ? err.message : String(err) } };
        }

        const respBuf = Buffer.from(
          JSON.stringify({ version: 1, requestId: req.requestId, ...reply }),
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
    const mock = await startTransactionalPluginDbDaemon();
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

  it("wires getGatewayStore through plugin.db IPC when NEXUS_PLUGIN_DB_TOKEN is configured (zero local gateway.db)", async () => {
    const mock = await startTransactionalPluginDbDaemon();
    try {
      const db = await getGatewayStore({
        NEXUS_PLUGIN_DB_TOKEN: "nx_plg_gateway_prod_boot",
        NEXUS_HOME: mock.nexusHome,
      });
      const mig = await db.execute("SELECT version, name FROM gateway_schema_migrations WHERE version = 13");
      expect(mig.rows).toMatchObject([{ version: 13, name: "im_messaging_core_v1" }]);
      const meta = await db.execute("SELECT id, durable_floor_seq FROM gateway_durable_queue_meta WHERE id = 1");
      expect(meta.rows).toMatchObject([{ id: 1, durable_floor_seq: 0 }]);
      expect(existsSync(path.join(mock.nexusHome, "gateway.db"))).toBe(false);
    } finally {
      await closeGatewayStore();
      await mock.close();
    }
  });
});
