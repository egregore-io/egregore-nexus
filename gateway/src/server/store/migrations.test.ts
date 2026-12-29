import { createClient, type Client } from "@libsql/client";
import { afterEach, describe, expect, it } from "vitest";

import {
  CURRENT_GATEWAY_SCHEMA_NAME,
  CURRENT_GATEWAY_SCHEMA_VERSION,
  migrateGatewayStore,
  parseExpectedGatewaySchemaTables,
  verifyGatewayPluginDbSchemaReady,
} from "./migrations";
import {
  OWNER_AGENT_ID_BACKFILL_MARKER,
  backfillGatewayOwnerAgentIds,
  backfillGatewayOwnerAgentIdsIfPending,
  resolveLocalOwnerAgentId,
  updateGatewayOwnerDisplayName,
} from "./ownerIdBackfill";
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
    } as unknown as GatewayPluginDbClient;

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

  it("adds owner_agent_id, backfills matching owner names, clears mismatches, and renames by id", async () => {
    const db = openMemoryDb();
    await migrateGatewayStore(db);

    for (const table of ["gateway_owner_devices", "gateway_peer_links", "gateway_peer_invites"]) {
      const cols = (await db.execute(`PRAGMA table_info(${table})`)).rows.map((r) => String(r.name));
      expect(cols).toContain("owner_agent_id");
    }

    await db.execute({
      sql: `INSERT INTO gateway_owner_devices
              (device_id, label, device_kind, auth_kind, public_key_spki_b64, key_epoch, role, owner_name, status, created_at, approved_at)
            VALUES
              ('dev_match', 'Phone', 'phone', 'ed25519', 'pk1', 1, 'owner', 'operator', 'active', 1, 1),
              ('dev_stale', 'Old', 'phone', 'ed25519', 'pk2', 1, 'owner', 'stale-label', 'active', 1, 1)`,
      args: [],
    });
    await db.execute({
      sql: `INSERT INTO gateway_peer_links
              (node_name, link_id, direction, owner_name, token_hash, created_at, updated_at)
            VALUES
              ('peer-a', 'lnk_a', 'outbound', 'operator', 'h1', 1, 1),
              ('peer-b', 'lnk_b', 'outbound', 'stale-label', 'h2', 1, 1)`,
      args: [],
    });
    await db.execute({
      sql: `INSERT INTO gateway_peer_invites
              (invite_id, node_name, owner_name, token_hash, expires_at, created_at)
            VALUES
              ('inv_a', 'peer-a', 'operator', 'ih1', 9999, 1),
              ('inv_b', 'peer-b', 'stale-label', 'ih2', 9999, 1)`,
      args: [],
    });

    const report = await backfillGatewayOwnerAgentIds(db, "h_owner1", "operator");
    expect(report).toEqual({ backfilled: 3, cleared: 3 });

    const devMatch = (await db.execute("SELECT owner_agent_id, owner_name FROM gateway_owner_devices WHERE device_id = 'dev_match'")).rows[0];
    const devStale = (await db.execute("SELECT owner_agent_id, owner_name FROM gateway_owner_devices WHERE device_id = 'dev_stale'")).rows[0];
    expect(devMatch).toMatchObject({ owner_agent_id: "h_owner1", owner_name: "operator" });
    expect(devStale).toMatchObject({ owner_agent_id: null, owner_name: null });

    const renamed = await updateGatewayOwnerDisplayName(db, "h_owner1", "New Label");
    expect(renamed).toBe(3);

    expect((await db.execute("SELECT owner_name FROM gateway_owner_devices WHERE device_id = 'dev_match'")).rows[0]).toMatchObject({ owner_name: "New Label" });
    expect((await db.execute("SELECT owner_name FROM gateway_peer_links WHERE link_id = 'lnk_a'")).rows[0]).toMatchObject({ owner_name: "New Label" });
    expect((await db.execute("SELECT owner_name FROM gateway_peer_invites WHERE invite_id = 'inv_a'")).rows[0]).toMatchObject({ owner_name: "New Label" });
    expect((await db.execute("SELECT owner_name FROM gateway_peer_links WHERE link_id = 'lnk_b'")).rows[0]).toMatchObject({ owner_name: null });
  });

  it("retries owner_agent_id backfill until an authoritative owner exists and ignores non-owner humans", async () => {
    const db = openMemoryDb();
    await db.execute(
      `CREATE TABLE identities_directory_v1 (
         agent_id TEXT PRIMARY KEY, name TEXT, tier TEXT, status TEXT,
         active_session_id TEXT, updated_at BIGINT
       )`,
    );
    await db.execute(
      `CREATE TABLE identities_metadata_v1 (
         agent_id TEXT PRIMARY KEY, metadata_json TEXT
       )`,
    );
    await migrateGatewayStore(db);
    await db.execute({
      sql: `INSERT INTO gateway_owner_devices
              (device_id, label, device_kind, auth_kind, public_key_spki_b64, key_epoch, role, owner_name, status, created_at, approved_at)
            VALUES
              ('dev_up_match', 'Laptop', 'desktop', 'ed25519', 'pk3', 1, 'owner', 'operator', 'active', 1, 1),
              ('dev_up_other', 'Old', 'phone', 'ed25519', 'pk4', 1, 'owner', 'other', 'active', 1, 1)`,
      args: [],
    });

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
      batch: async (steps: ReadonlyArray<{ sql: string; params?: unknown[] }>) => {
        for (const step of steps) {
          await db.execute({ sql: step.sql, args: (step.params ?? []) as never });
        }
      },
    } as unknown as GatewayPluginDbClient;

    // Missing owner must NOT stamp marker.
    await expect(backfillGatewayOwnerAgentIdsIfPending(pluginDb)).resolves.toBe(false);
    expect(await resolveLocalOwnerAgentId(db)).toBeNull();
    expect(
      (await db.execute({ sql: "SELECT next_id FROM gateway_id_sequences WHERE name = ?", args: [OWNER_AGENT_ID_BACKFILL_MARKER] })).rows.length,
    ).toBe(0);

    // Non-owner human alone (`h_aaa`, member) must NOT be selected and must NOT stamp marker.
    await db.execute(
      `INSERT INTO identities_directory_v1 (agent_id, name, tier, status, active_session_id, updated_at)
       VALUES ('h_aaa', 'other', 'member', 'active', NULL, 2)`,
    );
    await expect(backfillGatewayOwnerAgentIdsIfPending(pluginDb)).resolves.toBe(false);
    expect(await resolveLocalOwnerAgentId(db)).toBeNull();
    expect(
      (await db.execute({ sql: "SELECT next_id FROM gateway_id_sequences WHERE name = ?", args: [OWNER_AGENT_ID_BACKFILL_MARKER] })).rows.length,
    ).toBe(0);

    // Adding authoritative durable owner (`h_owner9`, admin) ahead of member `h_aaa` picks `h_owner9`.
    await db.execute(
      `INSERT INTO identities_directory_v1 (agent_id, name, tier, status, active_session_id, updated_at)
       VALUES ('h_owner9', 'operator', 'admin', 'active', NULL, 1)`,
    );
    expect(await resolveLocalOwnerAgentId(db)).toBe("h_owner9");
    await expect(backfillGatewayOwnerAgentIdsIfPending(pluginDb)).resolves.toBe(true);
    await expect(backfillGatewayOwnerAgentIdsIfPending(pluginDb)).resolves.toBe(false);

    expect((await db.execute("SELECT owner_agent_id, owner_name FROM gateway_owner_devices WHERE device_id = 'dev_up_match'")).rows[0])
      .toMatchObject({ owner_agent_id: "h_owner9", owner_name: "operator" });
    expect((await db.execute("SELECT owner_agent_id, owner_name FROM gateway_owner_devices WHERE device_id = 'dev_up_other'")).rows[0])
      .toMatchObject({ owner_agent_id: null, owner_name: null });
  });
});
