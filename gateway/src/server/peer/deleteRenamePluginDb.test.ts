// @vitest-environment node
import { DatabaseSync } from "node:sqlite";
import { describe, expect, it } from "vitest";

import { GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS } from "@server/store/durableExtendedSchema";
import type {
  GatewayPluginDbClient,
  PluginBatchResult,
  PluginQueryResult,
  PluginSqlParam,
  PluginSqlStatement,
} from "@server/store/pluginDbClient";
import { createPluginDbClientAdapter } from "@server/store/pluginDbClientAdapter";
import {
  deletePeerLink,
  getPeerLink,
  insertPeerLink,
  renamePeerLink,
} from "./store";

function toSqliteBindings(params?: readonly PluginSqlParam[]): Array<string | number | null | Uint8Array> {
  return (params ?? []).map((value) => {
    if (typeof value === "boolean") return value ? 1 : 0;
    return value;
  });
}

function createSqliteBackedPluginDb(sqlite: DatabaseSync): GatewayPluginDbClient {
  const client = {
    async query(sql: string, params?: readonly PluginSqlParam[]): Promise<PluginQueryResult> {
      const stmt = sqlite.prepare(sql);
      const rawRows = stmt.all(...toSqliteBindings(params)) as Array<Record<string, unknown>>;
      const columns = rawRows.length > 0 ? Object.keys(rawRows[0]!) : [];
      const rows = rawRows.map((row) => columns.map((col) => row[col]));
      return { columns, rows, truncated: false };
    },
    async execute(sql: string, params?: readonly PluginSqlParam[]): Promise<PluginBatchResult> {
      const res = sqlite.prepare(sql).run(...toSqliteBindings(params));
      const changes = Number(res.changes ?? 0);
      return { totalChanges: changes, statementChanges: [changes], elapsedMs: 1 };
    },
    async batch(statements: readonly PluginSqlStatement[]): Promise<PluginBatchResult> {
      sqlite.exec("BEGIN IMMEDIATE");
      try {
        const statementChanges: number[] = [];
        let totalChanges = 0;
        for (const item of statements) {
          const res = sqlite.prepare(item.sql).run(...toSqliteBindings(item.params));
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
  };
  return client as unknown as GatewayPluginDbClient;
}

function createAdapterDb(opts: { dropOptionalPeerTables?: boolean } = {}) {
  const sqlite = new DatabaseSync(":memory:");
  for (const sql of GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS) {
    sqlite.exec(sql);
  }
  if (opts.dropOptionalPeerTables) {
    sqlite.exec("DROP TABLE IF EXISTS gateway_peer_retired_labels");
    sqlite.exec("DROP TABLE IF EXISTS gateway_peer_dm_outbox");
  }
  const db = createPluginDbClientAdapter(createSqliteBackedPluginDb(sqlite));
  return { sqlite, db };
}

describe("peer link delete and rename over PluginDbClientAdapter", () => {
  it("deletes a peer link with all optional peer tables present", async () => {
    const { sqlite, db } = createAdapterDb();
    try {
      await insertPeerLink(db, {
        node: "box-alpha",
        direction: "outbound",
        url: "http://127.0.0.1:4199",
        mode: "owner",
        approvalState: "approved",
        token: "nxlink_delete-full-secret",
        now: 1000,
      });
      await db.execute({
        sql: `INSERT INTO gateway_peer_dm_outbox
              (delivery_id, origin_node, peer_node, peer_link_id, peer_link_generation, local_message_id, target_name, payload_json, status, attempts, created_at, updated_at)
              VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'queued', 0, ?, ?)`,
        args: ["del_out_1", "home", "box-alpha", "link_alpha", 1, "m_out_1", "agent1", "{}", 1000, 1000],
      });

      expect(await deletePeerLink(db, "box-alpha")).toBe(true);
      expect(await getPeerLink(db, "box-alpha")).toBeUndefined();

      const outbox = await db.execute({
        sql: "SELECT COUNT(*) AS c FROM gateway_peer_dm_outbox WHERE peer_node = ?",
        args: ["box-alpha"],
      });
      expect(Number(outbox.rows[0]?.c ?? 0)).toBe(0);

      const retired = await db.execute({
        sql: "SELECT label FROM gateway_peer_retired_labels WHERE label = ?",
        args: ["box-alpha"],
      });
      expect(retired.rows).toHaveLength(1);
    } finally {
      sqlite.close();
    }
  });

  it("deletes a peer link on a home without optional peer tables", async () => {
    const { sqlite, db } = createAdapterDb({ dropOptionalPeerTables: true });
    try {
      await insertPeerLink(db, {
        node: "box-legacy",
        direction: "outbound",
        url: "http://127.0.0.1:4198",
        mode: "talk",
        approvalState: "approved",
        token: "nxlink_delete-legacy-secret",
        now: 1000,
      });

      expect(await deletePeerLink(db, "box-legacy")).toBe(true);
      expect(await getPeerLink(db, "box-legacy")).toBeUndefined();
      expect(await deletePeerLink(db, "box-legacy")).toBe(false);
    } finally {
      sqlite.close();
    }
  });

  it("renames a peer link and reclaims its own retired label over PluginDbClientAdapter", async () => {
    const { sqlite, db } = createAdapterDb();
    try {
      await insertPeerLink(db, {
        node: "studio-a",
        direction: "outbound",
        url: "http://127.0.0.1:4197",
        mode: "owner",
        approvalState: "approved",
        token: "nxlink_rename-full-secret",
        now: 1000,
      });
      await db.execute({
        sql: `INSERT INTO gateway_peer_dm_outbox
              (delivery_id, origin_node, peer_node, peer_link_id, peer_link_generation, local_message_id, target_name, payload_json, status, attempts, created_at, updated_at)
              VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'queued', 0, ?, ?)`,
        args: ["del_ren_1", "home", "studio-a", "link_studio", 1, "m_ren_1", "agent1", "{}", 1000, 1000],
      });

      const first = await renamePeerLink(db, {
        fromLabel: "studio-a",
        toLabel: "studio-b",
        now: 2000,
      });
      expect(first.ok).toBe(true);
      if (first.ok) {
        expect(first.link.node).toBe("studio-b");
      }
      expect(await getPeerLink(db, "studio-a")).toBeUndefined();
      expect((await getPeerLink(db, "studio-b"))?.node).toBe("studio-b");

      const outboxAfter = await db.execute({
        sql: "SELECT peer_node FROM gateway_peer_dm_outbox WHERE delivery_id = ?",
        args: ["del_ren_1"],
      });
      expect(outboxAfter.rows[0]?.peer_node).toBe("studio-b");

      // Reclaiming the previously retired label exercises DELETE before INSERT/UPDATEs in tx.
      const reclaimed = await renamePeerLink(db, {
        fromLabel: "studio-b",
        toLabel: "studio-a",
        now: 3000,
      });
      expect(reclaimed.ok).toBe(true);
      if (reclaimed.ok) {
        expect(reclaimed.link.node).toBe("studio-a");
      }
    } finally {
      sqlite.close();
    }
  });

  it("renames a peer link on a home without optional peer tables", async () => {
    const { sqlite, db } = createAdapterDb({ dropOptionalPeerTables: true });
    try {
      await insertPeerLink(db, {
        node: "legacy-a",
        direction: "outbound",
        url: "http://127.0.0.1:4196",
        mode: "talk",
        approvalState: "approved",
        token: "nxlink_rename-legacy-secret",
        now: 1000,
      });

      const renamed = await renamePeerLink(db, {
        fromLabel: "legacy-a",
        toLabel: "legacy-b",
        now: 2000,
      });
      expect(renamed.ok).toBe(true);
      if (renamed.ok) {
        expect(renamed.link.node).toBe("legacy-b");
      }
      expect(await getPeerLink(db, "legacy-a")).toBeUndefined();
      expect((await getPeerLink(db, "legacy-b"))?.node).toBe("legacy-b");
    } finally {
      sqlite.close();
    }
  });
});
