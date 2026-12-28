import { createClient, type Client } from "@libsql/client";
import { afterEach, describe, expect, it } from "vitest";

import {
  CURRENT_GATEWAY_SCHEMA_NAME,
  CURRENT_GATEWAY_SCHEMA_VERSION,
  migrateGatewayStore,
  parseExpectedGatewaySchemaTables,
  verifyGatewayPluginDbSchemaReady,
} from "./migrations";
import type { GatewayPluginDbClient } from "./pluginDbClient";

describe("portable Gateway durable schema migrations", () => {
  const clients: Client[] = [];

  function openMemoryDb(): Client {
    const db = createClient({ url: ":memory:" });
    clients.push(db);
    return db;
  }

  afterEach(() => {
    for (const db of clients.splice(0)) db.close();
  });

  it("bootstraps every declared gateway_* table and reopens idempotently", async () => {
    const db = openMemoryDb();
    await migrateGatewayStore(db);
    await migrateGatewayStore(db);

    const expectedTables = parseExpectedGatewaySchemaTables();
    expect(expectedTables.length).toBeGreaterThan(20);

    const existing = new Set(
      (await db.execute("SELECT name FROM sqlite_master WHERE type = 'table'")).rows.map((r) =>
        String(r.name),
      ),
    );
    for (const spec of expectedTables) {
      expect(existing.has(spec.table)).toBe(true);
      const cols = new Set(
        (await db.execute(`PRAGMA table_info(${spec.table})`)).rows.map((r) => String(r.name)),
      );
      for (const col of spec.columns) {
        expect(cols.has(col)).toBe(true);
      }
    }

    const marker = (
      await db.execute("SELECT version, name FROM gateway_schema_migrations ORDER BY version DESC LIMIT 1")
    ).rows[0];
    expect(marker).toMatchObject({
      version: CURRENT_GATEWAY_SCHEMA_VERSION,
      name: CURRENT_GATEWAY_SCHEMA_NAME,
    });
  });

  it("additively upgrades gateway_ingress with caller_principal_id without losing existing rows", async () => {
    const db = openMemoryDb();
    await migrateGatewayStore(db);
    await db.execute({
      sql: `INSERT INTO gateway_ingress
            (idempotency_key, command_id, status, request_json, created_at, updated_at)
            VALUES ('k_keep', 'cmd_keep', 'accepted', '{}', 100, 100)`,
      args: [],
    });
    await db.execute("ALTER TABLE gateway_ingress DROP COLUMN caller_principal_id");
    await db.execute("UPDATE gateway_schema_migrations SET version = 13, name = 'gateway_durable_v13'");

    await migrateGatewayStore(db);

    const cols = (await db.execute("PRAGMA table_info(gateway_ingress)")).rows.map((r) => String(r.name));
    expect(cols).toContain("caller_principal_id");
    const row = (await db.execute("SELECT command_id, status FROM gateway_ingress WHERE idempotency_key = 'k_keep'")).rows[0];
    expect(row).toMatchObject({ command_id: "cmd_keep", status: "accepted" });
  });

  it("verifyGatewayPluginDbSchemaReady fails closed on unmarked stores and missing required columns", async () => {
    const db = openMemoryDb();
    await migrateGatewayStore(db);

    const pluginDb: GatewayPluginDbClient = {
      query: async (sql: string, params: unknown[] = []) => {
        const res = await db.execute({ sql, args: params as never });
        return {
          columns: res.columns,
          rows: res.rows.map((r) => res.columns.map((c) => (r as Record<string, unknown>)[c])),
        };
      },
      queryObjects: async <T,>(sql: string, params: unknown[] = []) => {
        const res = await db.execute({ sql, args: params as never });
        return { rows: res.rows.map((r) => ({ ...r })) as T[] };
      },
    } as GatewayPluginDbClient;

    // Healthy migrated store passes readiness verification.
    await expect(verifyGatewayPluginDbSchemaReady(pluginDb)).resolves.toMatchObject({
      schemaVersion: CURRENT_GATEWAY_SCHEMA_VERSION,
      name: CURRENT_GATEWAY_SCHEMA_NAME,
    });

    // Missing required column on a declared gateway_* table fails closed.
    await db.execute("ALTER TABLE gateway_ingress DROP COLUMN caller_principal_id");
    await expect(verifyGatewayPluginDbSchemaReady(pluginDb)).rejects.toThrow(/caller_principal_id/);

    // Restore column, then remove schema migration marker -> fails closed.
    await migrateGatewayStore(db);
    await db.execute("DELETE FROM gateway_schema_migrations");
    await expect(verifyGatewayPluginDbSchemaReady(pluginDb)).rejects.toThrow(/not initialized/i);
  });
});
