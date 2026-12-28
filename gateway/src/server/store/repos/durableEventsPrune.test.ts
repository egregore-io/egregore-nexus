// @vitest-environment node
import { DatabaseSync } from "node:sqlite";
import { describe, expect, it } from "vitest";

import { GATEWAY_DURABLE_SCHEMA_STATEMENTS } from "../durableSchema";
import { GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS } from "../durableExtendedSchema";
import type {
  GatewayPluginDbClient,
  PluginBatchResult,
  PluginQueryResult,
  PluginSqlParam,
  PluginSqlStatement,
} from "../pluginDbClient";
import { createPluginDbClientAdapter } from "../pluginDbClientAdapter";
import { formatErrorForLog } from "../storageErrors";
import { getDurableQueueMeta, pruneDurableEventsBatch } from "./durableEvents";

function toBindings(params?: readonly PluginSqlParam[]): Array<string | number | null | Uint8Array> {
  return (params ?? []).map((v) => (typeof v === "boolean" ? (v ? 1 : 0) : v));
}

function createAdapterDb() {
  const sqlite = new DatabaseSync(":memory:");
  for (const sql of [...GATEWAY_DURABLE_SCHEMA_STATEMENTS, ...GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS]) {
    sqlite.exec(sql);
  }
  const client = {
    async query(sql: string, params?: readonly PluginSqlParam[]): Promise<PluginQueryResult> {
      const rawRows = sqlite.prepare(sql).all(...toBindings(params)) as Array<Record<string, unknown>>;
      const columns = rawRows.length > 0 ? Object.keys(rawRows[0]!) : [];
      return { columns, rows: rawRows.map((row) => columns.map((col) => row[col])), truncated: false };
    },
    async execute(sql: string, params?: readonly PluginSqlParam[]): Promise<PluginBatchResult> {
      const res = sqlite.prepare(sql).run(...toBindings(params));
      const changes = Number(res.changes ?? 0);
      return { totalChanges: changes, statementChanges: [changes], elapsedMs: 1 };
    },
    async batch(statements: readonly PluginSqlStatement[]): Promise<PluginBatchResult> {
      sqlite.exec("BEGIN IMMEDIATE");
      try {
        const statementChanges: number[] = [];
        let totalChanges = 0;
        for (const item of statements) {
          const res = sqlite.prepare(item.sql).run(...toBindings(item.params));
          const changes = Number(res.changes ?? 0);
          statementChanges.push(changes);
          totalChanges += changes;
        }
        sqlite.exec("COMMIT");
        return { totalChanges, statementChanges, elapsedMs: 1 };
      } catch (error) {
        sqlite.exec("ROLLBACK");
        throw error;
      }
    },
  } as unknown as GatewayPluginDbClient;
  return { sqlite, db: createPluginDbClientAdapter(client) };
}

describe("durable event history pruning over PluginDbClientAdapter", () => {
  it("prunes expired and excess rows, advances durable_floor_seq, and keeps history bounded", async () => {
    const { sqlite, db } = createAdapterDb();
    try {
      // Seed 6 rows: 4 expired (seq 1..4), 1 pinned by an obligation (seq 2), 2 fresh (seq 5..6).
      for (let seq = 1; seq <= 6; seq += 1) {
        const occurredAt = seq <= 4 ? 1_000 + seq * 10 : 10_000 + seq * 10;
        await db.execute({
          sql: `INSERT INTO gateway_durable_events
                (seq, event_id, daemon_epoch, daemon_seq, topic, kind, occurred_at, payload_json, payload_bytes)
                VALUES (?, ?, 'boot_1', ?, 'messages', 'message.accepted', ?, '{}', 100)`,
          args: [seq, `ev_${seq}`, seq, occurredAt],
        });
      }
      await db.execute({
        sql: `INSERT INTO gateway_after_commit_obligations
              (event_id, daemon_epoch, seq, kind, event_json, state, attempts, created_at, updated_at)
              VALUES ('ev_2', 'boot_1', 2, 'message.accepted', '{}', 'pending', 0, 1020, 1020)`,
        args: [],
      });

      // Pass 1 with batchSize=2: deletes seq 1 and seq 3 (skipping obligation-pinned seq 2), signals hasMore=true.
      const pass1 = await pruneDurableEventsBatch(db, {
        cutoffMs: 5_000,
        maxRows: 100,
        maxBytes: 1_000_000,
        batchSize: 2,
        now: 12_000,
      });
      expect(pass1.deleted).toBe(2);
      expect(pass1.hasMore).toBe(true);
      expect(pass1.durableFloorSeq).toBe(3);
      expect(pass1.remainingRows).toBe(4);

      // Pass 2: deletes seq 4, leaves obligation-pinned seq 2 + fresh seq 5..6, signals hasMore=false.
      const pass2 = await pruneDurableEventsBatch(db, {
        cutoffMs: 5_000,
        maxRows: 100,
        maxBytes: 1_000_000,
        batchSize: 2,
        now: 12_001,
      });
      expect(pass2.deleted).toBe(1);
      expect(pass2.hasMore).toBe(false);
      expect(pass2.durableFloorSeq).toBe(4);
      expect(pass2.remainingRows).toBe(3);

      const meta = await getDurableQueueMeta(db);
      expect(meta.durableFloorSeq).toBe(4);
    } finally {
      sqlite.close();
    }
  });

  it("surfaces PLUGIN_DB_TX_INTERLEAVED_READ in formatErrorForLog instead of hiding the cause", async () => {
    const { sqlite, db } = createAdapterDb();
    try {
      const tx = await db.transaction("write");
      await tx.execute({
        sql: `INSERT INTO gateway_durable_queue_meta (id, durable_epoch, durable_floor_seq, updated_at)
              VALUES (1, 'ep_1', 0, 1000)
              ON CONFLICT(id) DO NOTHING`,
        args: [],
      });
      let caught: unknown;
      try {
        await tx.execute("SELECT durable_epoch FROM gateway_durable_queue_meta WHERE id = 1");
      } catch (error) {
        caught = error;
      } finally {
        await tx.rollback();
      }
      expect(caught).toBeInstanceOf(Error);
      const diag = formatErrorForLog(caught, {
        component: "projection",
        operation: "retention",
        fallbackClass: "projection_error",
      });
      expect(diag).toContain("rawCode=PLUGIN_DB_TX_INTERLEAVED_READ");
    } finally {
      sqlite.close();
    }
  });
});
