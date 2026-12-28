import { randomUUID } from "node:crypto";
import type { Client, Transaction } from "@libsql/client";
import { migrateGatewayStore } from "../store/migrations";
import { requireStoreInstanceId } from "./contextOwner";

export class AcpContextStoreError extends Error {
  constructor() { super("ACP context store unavailable"); this.name = "AcpContextStoreError"; }
}
type Reader = Pick<Transaction, "execute">;
// Independently versioned, identity-only extension. Baseline marker 9 and its
// canonical-table list intentionally remain untouched for old-reader rollback.
const definitions = {
  gateway_acp_context_schema: `CREATE TABLE gateway_acp_context_schema (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1), version INTEGER NOT NULL)`,
  gateway_acp_context_instance: `CREATE TABLE gateway_acp_context_instance (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1), instance_id TEXT NOT NULL UNIQUE)`,
  gateway_acp_context_aliases: `CREATE TABLE gateway_acp_context_aliases (
    alias TEXT PRIMARY KEY NOT NULL,
    owner_namespace TEXT NOT NULL CHECK(owner_namespace IN ('human','bearer-family','local-store')),
    owner_id TEXT NOT NULL, project TEXT NOT NULL,
    agent_id TEXT NOT NULL, backend_id TEXT NOT NULL,
    runtime_id TEXT NOT NULL, session_id TEXT NOT NULL,
    native_owner_generation TEXT NOT NULL, native_context_id TEXT NOT NULL,
    provenance TEXT NOT NULL, created_at INTEGER NOT NULL CHECK(created_at>=0))`,
  idx_gateway_acp_context_native_identity: `CREATE UNIQUE INDEX idx_gateway_acp_context_native_identity
    ON gateway_acp_context_aliases(owner_namespace,owner_id,project,backend_id,native_context_id,runtime_id,session_id,native_owner_generation)`,
} as const;
const normalize = (sql: string) => sql.replace(/\s+/g, " ").trim();

/** Strictly validate, never repair an existing unknown/partial/corrupt component. */
export async function readAcpStoreInstance(db: Reader): Promise<string> {
  try {
    const schema = await db.execute(`SELECT name,sql FROM sqlite_master WHERE name IN
      ('gateway_acp_context_schema','gateway_acp_context_instance','gateway_acp_context_aliases','idx_gateway_acp_context_native_identity')`);
    if (schema.rows.length !== Object.keys(definitions).length) throw new AcpContextStoreError();
    for (const [name, sql] of Object.entries(definitions)) {
      const row = schema.rows.find(row => row.name === name);
      if (typeof row?.sql !== "string" || normalize(row.sql) !== normalize(sql)) throw new AcpContextStoreError();
    }
    const marker = await db.execute("SELECT singleton,version FROM gateway_acp_context_schema");
    const instance = await db.execute("SELECT singleton,instance_id FROM gateway_acp_context_instance");
    if (marker.rows.length !== 1 || marker.rows[0]?.singleton !== 1 || marker.rows[0]?.version !== 1 || instance.rows.length !== 1 || instance.rows[0]?.singleton !== 1) throw new AcpContextStoreError();
    const id = instance.rows[0]?.instance_id; requireStoreInstanceId(id);
    return id;
  } catch { throw new AcpContextStoreError(); }
}

/** Explicit opt-in only: slice 1 does not call this from production bootstrap. */
export async function initializeAcpContextStore(db: Client): Promise<string> {
  let tx: Transaction | undefined;
  try {
    // The unchanged baseline reader owns all old tables and validation.
    await migrateGatewayStore(db);
    tx = await db.transaction("write");
    const existing = await tx.execute(`SELECT name FROM sqlite_master WHERE name IN
      ('gateway_acp_context_schema','gateway_acp_context_instance','gateway_acp_context_aliases','idx_gateway_acp_context_native_identity')`);
    if (existing.rows.length === 0) {
      const instanceId = `aci_${randomUUID()}`;
      for (const sql of Object.values(definitions)) await tx.execute(sql);
      await tx.execute("INSERT INTO gateway_acp_context_schema(singleton,version) VALUES(1,1)");
      await tx.execute({ sql: "INSERT INTO gateway_acp_context_instance(singleton,instance_id) VALUES(1,?)", args: [instanceId] });
      await tx.commit();
      return instanceId;
    }
    const instance = await readAcpStoreInstance(tx);
    await tx.commit();
    return instance;
  } catch {
    if (tx && !tx.closed) { try { await tx.rollback(); } catch { /* retain safe error */ } }
    throw new AcpContextStoreError();
  } finally { tx?.close(); }
}
