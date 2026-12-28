// @vitest-environment node
import { DatabaseSync } from "node:sqlite";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { Client } from "@libsql/client";
import { afterEach, describe, expect, it } from "vitest";

import { GATEWAY_DURABLE_SCHEMA_STATEMENTS } from "@server/store/durableSchema";
import { GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS } from "@server/store/durableExtendedSchema";
import { migrateGatewayStore } from "@server/store/migrations";
import type {
  GatewayPluginDbClient,
  PluginBatchResult,
  PluginQueryResult,
  PluginSqlParam,
  PluginSqlStatement,
} from "@server/store/pluginDbClient";
import { createPluginDbClientAdapter } from "@server/store/pluginDbClientAdapter";
import { loadOrCreateNodeSigningIdentity } from "@server/peer/nodeIdentity";
import { TunnelClient } from "@server/remote/tunnelClient";
import { makeDispatch } from "../../routes/api/v1/$";
import { asLocalOperator, testLocalOperatorDeps } from "../../test/localOperator";
import {
  DEFAULT_REMOTE_ACCESS_ENABLED,
  readRemoteAccessPolicy,
  resolveDefaultRemoteRelayUrl,
  updateRemoteAccessPolicy,
} from "./store";

const cleanups: Array<() => Promise<void> | void> = [];

afterEach(async () => {
  for (const fn of cleanups.splice(0).reverse()) {
    await fn();
  }
});

function toSqliteBindings(params?: readonly PluginSqlParam[]): Array<string | number | null | Uint8Array> {
  return (params ?? []).map((value) => (typeof value === "boolean" ? (value ? 1 : 0) : value));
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

function createAdapterDb() {
  const sqlite = new DatabaseSync(":memory:");
  for (const sql of GATEWAY_DURABLE_SCHEMA_STATEMENTS) sqlite.exec(sql);
  for (const sql of GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS) sqlite.exec(sql);
  const db = createPluginDbClientAdapter(createSqliteBackedPluginDb(sqlite));
  cleanups.push(() => {
    db.close();
    sqlite.close();
  });
  return { sqlite, db };
}

async function createNodeFixture(options: { relayUrl?: string } = {}) {
  const home = await mkdtemp(join(tmpdir(), "nexus-remote-policy-"));
  cleanups.push(() => rm(home, { recursive: true, force: true }));
  if (options.relayUrl) {
    await writeFile(
      join(home, "relays.json"),
      JSON.stringify({
        version: 1,
        relays: [{ id: "custom-default", label: "Default relay", url: options.relayUrl, default: true }],
      }),
      "utf8",
    );
  }
  const { sqlite, db } = createAdapterDb();
  const signing = loadOrCreateNodeSigningIdentity({
    nexusHome: home,
    readMachineId: () => `policy-machine-${home}`,
  });
  const dispatch = asLocalOperator(
    makeDispatch({
      db: async () => db,
      canonicalDb: () => db,
      nexusHome: home,
      nodeSigningIdentity: () => signing,
      ...testLocalOperatorDeps,
    }),
  );
  return { home, sqlite, db, signing, dispatch };
}

describe("remote access default relay policy and chosenAt semantics", () => {
  it("starts untouched computers with carrierMode=relay, default relayUrl, enabled=false, chosenAt=null, and zero writes on read", async () => {
    const expectedDefault = "https://relay-default.example.test";
    const { home, db, signing, dispatch } = await createNodeFixture({ relayUrl: expectedDefault });

    expect(DEFAULT_REMOTE_ACCESS_ENABLED).toBe(false);
    expect(resolveDefaultRemoteRelayUrl({}, { nexusHome: home })).toBe(expectedDefault);

    // GET /api/v1/admin/settings/remote-access returns default relay suggestion and chosenAt=null.
    const settingsRes = await dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access"),
    );
    expect(settingsRes.status).toBe(200);
    expect(await settingsRes.json()).toMatchObject({
      enabled: false,
      carrierMode: "relay",
      relayUrl: expectedDefault,
      defaultRelayUrl: expectedDefault,
      chosenAt: null,
      tunnelStatus: { state: "disabled" },
    });

    // GET /api/v1/devices returns the exact same shape under remoteAccess.
    const devicesRes = await dispatch(new Request("http://127.0.0.1/api/v1/devices"));
    expect(devicesRes.status).toBe(200);
    const devicesBody = (await devicesRes.json()) as { remoteAccess: Record<string, unknown> };
    expect(devicesBody.remoteAccess).toMatchObject({
      enabled: false,
      carrierMode: "relay",
      relayUrl: expectedDefault,
      defaultRelayUrl: expectedDefault,
      chosenAt: null,
    });

    // Neither read wrote any row into gateway_remote_access_policy.
    const rawRows = await db.execute("SELECT COUNT(*) AS c FROM gateway_remote_access_policy");
    expect(Number(rawRows.rows[0]?.c ?? 0)).toBe(0);

    // With enabled=false, TunnelClient opens zero connections even though carrierMode=relay and relayUrl is set.
    const tunnelClient = new TunnelClient({
      db: () => db,
      nodeSigningIdentity: () => signing,
      fetchHandler: async () => new Response("ok"),
    });
    await tunnelClient.start();
    cleanups.push(() => tunnelClient.stop());
    expect(tunnelClient.getStatus().state).toBe("disabled");
    expect(tunnelClient.getStatus().relayUrl).toBeNull();
  });

  it("still requires relayConsentAccepted=true when enabling relay, and stamps chosenAt on explicit off or direct choice", async () => {
    const expectedDefault = "https://relay-default.example.test";
    const { db, dispatch } = await createNodeFixture({ relayUrl: expectedDefault });

    // Enabling relay without consent fails with clear error code relay_consent_required.
    const noConsent = await dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ enabled: true }),
      }),
    );
    expect(noConsent.status).toBe(400);
    expect(await noConsent.json()).toMatchObject({
      error: { code: "relay_consent_required" },
    });
    // Failed PUT did not stamp chosenAt.
    expect((await readRemoteAccessPolicy(db)).chosenAt).toBeNull();

    // Explicit PUT switching off counts as chosen so "off on purpose" stays distinguishable from untouched.
    const explicitOff = await dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ enabled: false, carrierMode: "direct" }),
      }),
    );
    expect(explicitOff.status).toBe(200);
    const offBody = (await explicitOff.json()) as { chosenAt: number | null; carrierMode: string; enabled: boolean; relayUrl: string | null };
    expect(offBody.enabled).toBe(false);
    expect(offBody.carrierMode).toBe("direct");
    expect(offBody.relayUrl).toBeNull();
    expect(typeof offBody.chosenAt).toBe("number");

    // Re-reading preserves the explicit off + direct choice instead of reverting to default relay.
    const reread = await readRemoteAccessPolicy(db);
    expect(reread.enabled).toBe(false);
    expect(reread.carrierMode).toBe("direct");
    expect(reread.relayUrl).toBeNull();
    expect(reread.chosenAt).toBe(offBody.chosenAt);

    // Enabling with consent succeeds and stamps chosenAt + relayConsentAt.
    const enabledRelay = await updateRemoteAccessPolicy(db, {
      enabled: true,
      carrierMode: "relay",
      relayUrl: expectedDefault,
      relayConsentAccepted: true,
      now: 1_750_000_000_000,
    });
    expect(enabledRelay.enabled).toBe(true);
    expect(enabledRelay.carrierMode).toBe("relay");
    expect(enabledRelay.relayUrl).toBe(expectedDefault);
    expect(enabledRelay.chosenAt).toBe(1_750_000_000_000);
    expect(enabledRelay.relayConsentAt).toBe(1_750_000_000_000);
  });

  it("treats existing computers (paired devices or existing configured address) as chosen without altering their policy", async () => {
    // 1. Existing computer with paired device and no policy row stays direct with non-null chosenAt.
    const withDevice = await createNodeFixture({ relayUrl: "https://relay-default.example.test" });
    await withDevice.db.execute({
      sql: `INSERT INTO gateway_owner_devices
            (device_id, label, role, device_kind, auth_kind, public_key_spki_b64, key_epoch, status, grant_revision, created_at, approved_at)
            VALUES ('dev_existing', 'Phone', 'device', 'phone', 'webauthn_es256', 'pk', 1, 'active', 1, 1000, 1000)`,
      args: [],
    });
    const devicePolicy = await readRemoteAccessPolicy(withDevice.db, { nexusHome: withDevice.home });
    expect(devicePolicy.carrierMode).toBe("direct");
    expect(devicePolicy.relayUrl).toBeNull();
    expect(devicePolicy.chosenAt).not.toBeNull();

    // 2. Existing computer upgraded from a table without chosen_at and a configured public_url stays untouched.
    const upgraded = await createNodeFixture({ relayUrl: "https://relay-default.example.test" });
    upgraded.sqlite.exec("DROP TABLE gateway_remote_access_policy");
    upgraded.sqlite.exec(`
      CREATE TABLE gateway_remote_access_policy (
        id BIGINT PRIMARY KEY CHECK (id = 1),
        enabled BIGINT NOT NULL DEFAULT 0,
        carrier_mode TEXT NOT NULL DEFAULT 'none',
        public_url TEXT,
        relay_url TEXT,
        relay_consent_at BIGINT,
        relay_consent_host TEXT,
        policy_revision BIGINT NOT NULL DEFAULT 1,
        core_sync_pending BIGINT NOT NULL DEFAULT 0,
        last_synced_policy_revision BIGINT NOT NULL DEFAULT 0,
        updated_at BIGINT NOT NULL
      )
    `);
    await upgraded.db.execute({
      sql: `INSERT INTO gateway_remote_access_policy
            (id, enabled, carrier_mode, public_url, relay_url, relay_consent_at, relay_consent_host, policy_revision, updated_at)
            VALUES (1, 0, 'direct', 'https://home.example.test', NULL, NULL, NULL, 2, 1700000123000)`,
      args: [],
    });

    // Additive migration adds chosen_at cleanly.
    await migrateGatewayStore(upgraded.db);
    const migratedPolicy = await readRemoteAccessPolicy(upgraded.db, { nexusHome: upgraded.home });
    expect(migratedPolicy.enabled).toBe(false);
    expect(migratedPolicy.carrierMode).toBe("direct");
    expect(migratedPolicy.publicUrl).toBe("https://home.example.test");
    expect(migratedPolicy.relayUrl).toBeNull();
    expect(migratedPolicy.chosenAt).toBe(1700000123000);
  });

  it("falls back cleanly when the daemon IPC reports a table-qualified missing chosen_at column", async () => {
    let calls = 0;
    const fakeDb = {
      execute: async (stmt: string | { sql: string }) => {
        calls += 1;
        const sql = typeof stmt === "string" ? stmt : stmt.sql;
        if (calls === 1 && sql.includes("chosen_at")) {
          throw new Error("no such column: g.chosen_at");
        }
        return {
          rows: [
            {
              enabled: 0,
              carrier_mode: "direct",
              public_url: "https://upgraded.example.test",
              relay_url: null,
              relay_consent_at: null,
              relay_consent_host: null,
              policy_revision: 2,
              updated_at: 1700000123000,
            },
          ],
        };
      },
    };
    const policy = await readRemoteAccessPolicy(fakeDb as any);
    expect(calls).toBe(2);
    expect(policy.publicUrl).toBe("https://upgraded.example.test");
    expect(policy.chosenAt).toBe(1700000123000);
  });

  it("never records hostless relay consent when relayUrl is null and reads saved policies even when unused default relay env is invalid", async () => {
    const expectedDefault = "https://relay-default.example.test";
    const { home, db, dispatch } = await createNodeFixture({ relayUrl: expectedDefault });

    // 1. PUT enabled:false with relayUrl:null and relayConsentAccepted:true must NOT stamp hostless consent.
    const disableNullRelayRes = await dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          enabled: false,
          carrierMode: "relay",
          relayUrl: null,
          relayConsentAccepted: true,
        }),
      }),
    );
    expect(disableNullRelayRes.status).toBe(200);
    const afterDisable = (await disableNullRelayRes.json()) as Record<string, unknown>;
    expect(afterDisable.relayConsentAt).toBeNull();
    expect(afterDisable.relayConsentHost).toBeNull();

    // 2. Subsequent PUT enabled:true without consent MUST fail 400 relay_consent_required (not 200 with null host).
    const enableWithoutConsent = await dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ enabled: true }),
      }),
    );
    expect(enableWithoutConsent.status).toBe(400);
    expect(await enableWithoutConsent.json()).toMatchObject({
      error: { code: "relay_consent_required" },
    });

    // 3. Even if a legacy/corrupt row already had relay_consent_at set with NULL relay_consent_host,
    //    enabling relay without fresh consent for the actual host MUST still fail closed.
    await db.execute({
      sql: "UPDATE gateway_remote_access_policy SET relay_consent_at = 1700000000000, relay_consent_host = NULL WHERE id = 1",
      args: [],
    });
    const enableWithHostlessRow = await dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ enabled: true }),
      }),
    );
    expect(enableWithHostlessRow.status).toBe(400);
    expect(await enableWithHostlessRow.json()).toMatchObject({
      error: { code: "relay_consent_required" },
    });

    // 4. Saved policy reads cleanly even when NEXUS_REMOTE_RELAY_URL is invalid/malformed.
    await updateRemoteAccessPolicy(db, {
      enabled: true,
      carrierMode: "direct",
      publicUrl: "https://saved-direct.example.test",
      now: 1_760_000_000_000,
    });
    const prevEnv = process.env.NEXUS_REMOTE_RELAY_URL;
    process.env.NEXUS_REMOTE_RELAY_URL = "ftp://invalid-unused-default.example";
    try {
      const saved = await readRemoteAccessPolicy(db, { nexusHome: home });
      expect(saved.enabled).toBe(true);
      expect(saved.carrierMode).toBe("direct");
      expect(saved.publicUrl).toBe("https://saved-direct.example.test");
      expect(saved.chosenAt).toBe(1_760_000_000_000);

      const getRes = await dispatch(
        new Request("http://127.0.0.1/api/v1/admin/settings/remote-access"),
      );
      expect(getRes.status).toBe(200);
      expect(await getRes.json()).toMatchObject({
        enabled: true,
        carrierMode: "direct",
        publicUrl: "https://saved-direct.example.test",
        defaultRelayUrl: null,
      });
    } finally {
      if (prevEnv === undefined) delete process.env.NEXUS_REMOTE_RELAY_URL;
      else process.env.NEXUS_REMOTE_RELAY_URL = prevEnv;
    }
  });
});

void ({} as Client);
