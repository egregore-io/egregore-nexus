import { randomUUID } from "node:crypto";
import type { Client, Row, Transaction } from "@libsql/client";
import { copyContextOwner, requireContextText, requireStoreInstanceId, type AcpContextOwner } from "./contextOwner";
import { readAcpStoreInstance } from "./contextStore";

export interface AcpContextBinding {
  readonly agentId: string;
  readonly backendId: string;
  readonly runtimeId: string;
  readonly sessionId: string;
  readonly nativeOwnerGeneration: string;
}
/**
 * Trusted-input precondition: a captured adapter must certify this locator,
 * provenance and exact native-owner generation. No request-supplied native ID,
 * channel-local primary/context-* ID, projected row or synthetic test value is
 * attestation. Slice 1 supplies NO adapter door or native lifecycle operations.
 */
export interface AcpNativeContextDescriptor extends AcpContextBinding {
  readonly nativeContextId: string;
  readonly provenance: string;
}
export interface AcpContextRecord {
  readonly alias: string;
  readonly owner: AcpContextOwner;
  readonly descriptor: AcpNativeContextDescriptor;
  readonly createdAt: number;
}
export interface AcpSessionRegistryDeps {
  /** Existing Gateway serialized writer, not a new independent database. */
  readonly db: Client;
  readonly storeInstanceId: string;
  /**
   * Mandatory trusted current check: resolve authenticated owner AND operation
   * scopes/target ACL, plus exact current backend/runtime/session/native-owner
   * generation. Must reread evidence each call, never return a cached grant.
   * Future adapter wiring must supply native-generation evidence separately;
   * makeAcpContextOwnerResolver alone does not certify that evidence.
   */
  readonly authorize: (target: AcpContextBinding, operation: "register" | "resolve") => Promise<{ owner: AcpContextOwner; binding: AcpContextBinding }>;
}
export class AcpContextRegistryError extends Error {
  constructor() { super("ACP context registry unavailable or denied"); this.name = "AcpContextRegistryError"; }
}

const bindingFields = ["agentId", "backendId", "runtimeId", "sessionId", "nativeOwnerGeneration"] as const;
const descriptorFields = [...bindingFields, "nativeContextId", "provenance"] as const;
function plainFields(value: object, fields: readonly string[]) {
  if (!value || Object.getPrototypeOf(value) !== Object.prototype || Object.keys(value).length !== fields.length || Object.keys(value).some(key => !fields.includes(key))) throw new AcpContextRegistryError();
}
function copyBinding(value: AcpContextBinding): AcpContextBinding {
  plainFields(value, bindingFields);
  for (const field of bindingFields) requireContextText(value[field]);
  return Object.freeze({ agentId: value.agentId, backendId: value.backendId, runtimeId: value.runtimeId, sessionId: value.sessionId, nativeOwnerGeneration: value.nativeOwnerGeneration });
}
function descriptorBinding(value: AcpNativeContextDescriptor): AcpContextBinding {
  return copyBinding({ agentId: value.agentId, backendId: value.backendId, runtimeId: value.runtimeId, sessionId: value.sessionId, nativeOwnerGeneration: value.nativeOwnerGeneration });
}
function copyDescriptor(value: AcpNativeContextDescriptor): AcpNativeContextDescriptor {
  plainFields(value, descriptorFields);
  const binding = descriptorBinding(value);
  requireContextText(value.nativeContextId, 1024); requireContextText(value.provenance);
  return Object.freeze({ ...binding, nativeContextId: value.nativeContextId, provenance: value.provenance });
}
const sameOwner = (a: AcpContextOwner, b: AcpContextOwner) => a.namespace === b.namespace && a.id === b.id && a.project === b.project;
const sameBinding = (a: AcpContextBinding, b: AcpContextBinding) => bindingFields.every(field => a[field] === b[field]);
const sameDescriptor = (a: AcpNativeContextDescriptor, b: AcpNativeContextDescriptor) => descriptorFields.every(field => a[field] === b[field]);
function requireAlias(value: unknown): asserts value is string {
  if (typeof value !== "string" || !/^acp_[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/.test(value)) throw new AcpContextRegistryError();
}
function recordFromRow(row: Row): AcpContextRecord {
  requireAlias(row.alias);
  if (typeof row.created_at !== "number" || !Number.isSafeInteger(row.created_at) || row.created_at < 0) throw new AcpContextRegistryError();
  const owner = copyContextOwner({ namespace: row.owner_namespace, id: row.owner_id, project: row.project } as AcpContextOwner);
  const descriptor = copyDescriptor({
    agentId: row.agent_id, backendId: row.backend_id, runtimeId: row.runtime_id,
    sessionId: row.session_id, nativeOwnerGeneration: row.native_owner_generation,
    nativeContextId: row.native_context_id, provenance: row.provenance,
  } as AcpNativeContextDescriptor);
  return Object.freeze({ alias: row.alias, owner, descriptor, createdAt: row.created_at });
}

/**
 * Internal identity-metadata repository, not an ACP endpoint or live handle.
 * Authorization is deliberately outside interactive transactions: the existing
 * Gateway client's transaction holds its serialization gate, so running an
 * authorizer against that client while holding the gate would deadlock.
 *
 * Authorization linearizes before the write and before disclosure, NOT at
 * commit. Authority loss during the transaction or after commit refuses
 * disclosure; exact immutable metadata may remain for a later currently
 * authorized, same-owner idempotent retry. Never retry native work or rebind.
 * Owner/project partitioning ensures retained foreign rows cannot change a
 * valid registration's result shape. Separate aliases confer no sharing grant.
 */
export function makeAcpSessionRegistry(deps: AcpSessionRegistryDeps) {
  try {
    if (!deps || typeof deps.authorize !== "function" || !deps.db) throw new AcpContextRegistryError();
    requireStoreInstanceId(deps.storeInstanceId);
  } catch { throw new AcpContextRegistryError(); }
  const { db, storeInstanceId, authorize } = deps;
  const checkStore = async (reader: Pick<Transaction, "execute"> = db) => {
    if (await readAcpStoreInstance(reader) !== storeInstanceId) throw new AcpContextRegistryError();
  };
  const check = async (target: AcpContextBinding, operation: "register" | "resolve", expected?: AcpContextOwner) => {
    const current = await authorize(target, operation);
    const owner = copyContextOwner(current.owner);
    if (!sameBinding(copyBinding(current.binding), target) || (expected && !sameOwner(owner, expected)) || (owner.namespace === "local-store" && owner.id !== storeInstanceId)) throw new AcpContextRegistryError();
    return owner;
  };
  const finish = async (target: AcpContextBinding, operation: "register" | "resolve", owner: AcpContextOwner) => {
    await check(target, operation, owner);
    await checkStore();
    await check(target, operation, owner);
  };

  return Object.freeze({
    async register(input: AcpNativeContextDescriptor): Promise<string> {
      let tx: Transaction | undefined;
      try {
        // Copy before the first await: neither caller mutation nor unknown fields
        // can become persisted identity, prompts, callbacks or credentials.
        const descriptor = copyDescriptor(input); const target = descriptorBinding(descriptor);
        const owner = await check(target, "register");
        await checkStore(); await check(target, "register", owner);
        tx = await db.transaction("write");
        await checkStore(tx);
        const lookup = {
          sql: `SELECT * FROM gateway_acp_context_aliases WHERE owner_namespace=? AND owner_id=? AND project=? AND backend_id=? AND native_context_id=? AND runtime_id=? AND session_id=? AND native_owner_generation=?`,
          args: [owner.namespace, owner.id, owner.project, descriptor.backendId, descriptor.nativeContextId, descriptor.runtimeId, descriptor.sessionId, descriptor.nativeOwnerGeneration],
        };
        const existing = await tx.execute(lookup);
        let record: AcpContextRecord;
        let verifyInserted: { alias: string; createdAt: number } | undefined;
        if (existing.rows.length === 1) {
          record = recordFromRow(existing.rows[0]!);
          if (!sameOwner(record.owner, owner) || !sameDescriptor(record.descriptor, descriptor)) throw new AcpContextRegistryError();
        } else {
          if (existing.rows.length !== 0) throw new AcpContextRegistryError();
          const alias = `acp_${randomUUID()}`; const createdAt = Date.now();
          const inserted = await tx.execute({
            sql: `INSERT INTO gateway_acp_context_aliases(alias,owner_namespace,owner_id,project,agent_id,backend_id,runtime_id,session_id,native_owner_generation,native_context_id,provenance,created_at)
                  VALUES(?,?,?,?,?,?,?,?,?,?,?,?)`,
            args: [alias, owner.namespace, owner.id, owner.project, descriptor.agentId, descriptor.backendId, descriptor.runtimeId, descriptor.sessionId, descriptor.nativeOwnerGeneration, descriptor.nativeContextId, descriptor.provenance, createdAt],
          });
          if (inserted.rowsAffected !== 1) throw new AcpContextRegistryError();
          verifyInserted = { alias, createdAt };
          record = Object.freeze({ alias, owner, descriptor, createdAt });
        }
        await tx.commit();
        if (verifyInserted) {
          const stored = await db.execute(lookup);
          if (stored.rows.length !== 1) throw new AcpContextRegistryError();
          record = recordFromRow(stored.rows[0]!);
          if (record.alias !== verifyInserted.alias || record.createdAt !== verifyInserted.createdAt || !sameOwner(record.owner, owner) || !sameDescriptor(record.descriptor, descriptor)) throw new AcpContextRegistryError();
        }
        // No current-authority callback runs under the store transaction gate.
        await finish(target, "register", owner);
        return record.alias;
      } catch {
        if (tx && !tx.closed) { try { await tx.rollback(); } catch { /* retain safe error */ } }
        throw new AcpContextRegistryError();
      } finally { tx?.close(); }
    },
    async resolve(alias: string, input: AcpContextBinding): Promise<AcpContextRecord> {
      try {
        requireAlias(alias); const target = copyBinding(input);
        const owner = await check(target, "resolve");
        await checkStore(); await check(target, "resolve", owner);
        const found = await db.execute({
          sql: `SELECT * FROM gateway_acp_context_aliases WHERE alias=? AND owner_namespace=? AND owner_id=? AND project=?`,
          args: [alias, owner.namespace, owner.id, owner.project],
        });
        if (found.rows.length !== 1) throw new AcpContextRegistryError();
        const record = recordFromRow(found.rows[0]!);
        if (!sameOwner(record.owner, owner) || !sameBinding(record.descriptor, target)) throw new AcpContextRegistryError();
        await finish(target, "resolve", owner);
        return record;
      } catch { throw new AcpContextRegistryError(); }
    },
  });
}
