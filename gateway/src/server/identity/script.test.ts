// @vitest-environment node
// T-1234: a system identity's script holds one Gateway `script` credential (`nx_script_*`). It is
// minted, verified and revoked by the one credentials table, carries the daemon session the
// Gateway registered for it, and resolves to a tier-system agent principal.
import { createHash } from "node:crypto";

import { createClient, type Client } from "@libsql/client";
import { afterEach, describe, expect, it } from "vitest";

import { Kind, Locality, Tier } from "@shared/types";

import { SYSTEM_IDENTITY_SCOPES } from "../auth/principal";
import { identityFromBearer } from "../auth/requestIdentity";
import { initSchema } from "../conversation/store";
import { applyDomain2DurableTestSchema } from "../../test/domain2DurableTestDb";
import {
  currentScript,
  issueScriptCredential,
  latestScriptBinding,
  revokeScriptCredentials,
} from "./script";

const dbs: Client[] = [];
afterEach(() => {
  for (const db of dbs.splice(0)) db.close();
});

async function freshDb(): Promise<Client> {
  const db = createClient({ url: ":memory:" });
  dbs.push(db);
  await initSchema(db);
  await applyDomain2DurableTestSchema(db);
  return db;
}

const SCRIPT = {
  agentId: "a_backup",
  name: "backup-job",
  project: "default",
  sessionId: "s_backup",
  clientKey: "ck_backup_session",
};
const NOW = 1_800_000_000_000;

describe("script credentials", () => {
  it("mints an nx_script token stored only as its hash", async () => {
    const db = await freshDb();
    const issued = await issueScriptCredential(db, SCRIPT, { now: NOW });
    expect(issued.token).toMatch(/^nx_script_[A-Za-z0-9_-]{43}$/);
    const rows = await db.execute("SELECT kind, principal_id, secret_hash FROM gateway_credentials");
    expect(rows.rows).toHaveLength(1);
    expect(rows.rows[0]).toMatchObject({
      kind: "script",
      principal_id: "a_backup",
      secret_hash: createHash("sha256").update(issued.token).digest("hex"),
    });
    const dump = JSON.stringify((await db.execute("SELECT * FROM gateway_credentials")).rows);
    expect(dump).not.toContain(issued.token);
  });

  it("resolves to a local tier-system app principal bound to its daemon session", async () => {
    const db = await freshDb();
    const { token, credentialId } = await issueScriptCredential(db, SCRIPT, { now: NOW });
    const principal = await currentScript(token, { db, now: () => NOW + 1 });
    expect(principal).toMatchObject({
      id: `script:${credentialId}`,
      name: "backup-job",
      project: "default",
      kind: Kind.App,
      locality: Locality.Local,
      tier: Tier.System,
      credentialFacet: "machine",
      agentId: "a_backup",
      sessionId: "s_backup",
      runtimeId: "s_backup",
      clientKey: "ck_backup_session",
      tokenId: credentialId,
    });
  });

  it("carries exactly the system identity scope list (the operator's list A), never admin or provider scopes", async () => {
    const db = await freshDb();
    const { token } = await issueScriptCredential(db, SCRIPT, { now: NOW });
    const principal = await currentScript(token, { db, now: () => NOW + 1 });
    expect(principal?.scopes).toEqual([...SYSTEM_IDENTITY_SCOPES].sort());
    for (const forbidden of ["admin:*", "mcp:provide", "runtime:register", "agent:lifecycle", "agent:launch"]) {
      expect(principal?.scopes).not.toContain(forbidden);
    }
  });

  it("is accepted as an Authorization bearer by the request identity resolver", async () => {
    const db = await freshDb();
    const { token } = await issueScriptCredential(db, SCRIPT, { now: NOW });
    const principal = await identityFromBearer(token, { db: () => db, now: () => NOW + 1 } as never);
    expect(principal?.tier).toBe(Tier.System);
    expect(principal?.agentId).toBe("a_backup");
  });

  it("is not accepted as a REST bearer token, and a bearer is not accepted as a script", async () => {
    const db = await freshDb();
    const { token } = await issueScriptCredential(db, SCRIPT, { now: NOW });
    await db.execute({
      sql: "UPDATE gateway_credentials SET kind = 'bearer'",
      args: [],
    });
    expect(await currentScript(token, { db, now: () => NOW + 1 })).toBeNull();
  });

  it("a new issue revokes the earlier script credential of the same identity only", async () => {
    const db = await freshDb();
    const first = await issueScriptCredential(db, SCRIPT, { now: NOW });
    const other = await issueScriptCredential(
      db,
      { ...SCRIPT, agentId: "a_other", name: "other-job" },
      { now: NOW },
    );
    const second = await issueScriptCredential(db, SCRIPT, { now: NOW + 10 });
    expect(await currentScript(first.token, { db, now: () => NOW + 20 })).toBeNull();
    expect(await currentScript(second.token, { db, now: () => NOW + 20 })).not.toBeNull();
    expect(await currentScript(other.token, { db, now: () => NOW + 20 })).not.toBeNull();
  });

  it("revoking an identity's script credentials refuses its live token", async () => {
    const db = await freshDb();
    const { token } = await issueScriptCredential(db, SCRIPT, { now: NOW });
    expect(await revokeScriptCredentials(db, "a_backup", NOW + 5)).toBe(1);
    expect(await currentScript(token, { db, now: () => NOW + 6 })).toBeNull();
    expect(await revokeScriptCredentials(db, "a_backup", NOW + 7)).toBe(0);
  });

  it("latestScriptBinding returns the live credential's daemon session, never a revoked one", async () => {
    const db = await freshDb();
    expect(await latestScriptBinding(db, "a_backup", NOW)).toBeNull();
    await issueScriptCredential(db, SCRIPT, { now: NOW });
    expect(await latestScriptBinding(db, "a_backup", NOW + 1)).toEqual({
      sessionId: "s_backup",
      clientKey: "ck_backup_session",
    });
    await revokeScriptCredentials(db, "a_backup", NOW + 2);
    expect(await latestScriptBinding(db, "a_backup", NOW + 3)).toBeNull();
  });
});
