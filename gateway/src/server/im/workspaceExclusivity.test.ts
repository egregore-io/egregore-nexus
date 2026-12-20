// R3 (prism hold on 110c4cf2): one workspace per provider is enforced inside the write itself.
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

import type { Client } from "@libsql/client";
import { afterEach, describe, expect, it } from "vitest";

import { createGatewayStore } from "@server/store/client";
import { applyGatewayDurableTestSchema } from "@server/store/tests/durableTestSchema";
import { addImPolicyRule } from "./policy";
import { createImAccount, pinImAccountWorkspace } from "./accounts";

const cleanups: Array<() => Promise<void> | void> = [];
afterEach(async () => { for (const cleanup of cleanups.splice(0).reverse()) await cleanup(); });

async function store(): Promise<Client> {
  const root = await mkdtemp(join(tmpdir(), "nexus-im-ws-"));
  cleanups.push(() => rm(root, { recursive: true, force: true }));
  const db = await createGatewayStore({ url: `file:${join(root, "gateway.db")}` });
  await applyGatewayDurableTestSchema(db);
  cleanups.push(() => db.close());
  return db;
}

const account = (accountId: string, workspace?: string) => ({
  accountId, adapter: "slack", provider: "slack", agentId: `a_${accountId}`, agentName: accountId,
  ...(workspace === undefined ? {} : { workspace }),
});

describe("provider workspace exclusivity", () => {
  it("create/create: concurrent creates for different workspaces, exactly one wins", async () => {
    const db = await store();
    const results = await Promise.allSettled([createImAccount(db, account("a", "T1")), createImAccount(db, account("b", "T2"))]);
    expect(results.filter((r) => r.status === "fulfilled")).toHaveLength(1);
    expect(results.filter((r) => r.status === "rejected").map((r) => String((r as PromiseRejectedResult).reason)))
      .toEqual([expect.stringContaining("one workspace per provider")]);
  });

  it("pin/pin: two unset accounts pinning different workspaces, exactly one wins", async () => {
    const db = await store();
    await createImAccount(db, account("a"));
    await createImAccount(db, account("b"));
    const pins = await Promise.all([pinImAccountWorkspace(db, "a", "T1"), pinImAccountWorkspace(db, "b", "T2")]);
    expect(pins.filter((pin) => pin.ok)).toHaveLength(1);
    expect(pins.filter((pin) => !pin.ok)).toEqual([{ ok: false, reason: "workspace_conflict" }]);
    const rows = (await db.execute("SELECT workspace FROM gateway_im_accounts WHERE workspace != ''")).rows;
    expect(rows).toHaveLength(1);
  });

  it("mixed create/pin: an unset account pins T1 while another is created for T2, exactly one wins", async () => {
    const db = await store();
    await createImAccount(db, account("a"));
    const [pin, created] = await Promise.allSettled([pinImAccountWorkspace(db, "a", "T1"), createImAccount(db, account("b", "T2"))]);
    const pinOk = pin.status === "fulfilled" && pin.value.ok;
    const createOk = created.status === "fulfilled";
    expect(Number(pinOk) + Number(createOk)).toBe(1);
    const workspaces = (await db.execute("SELECT DISTINCT workspace FROM gateway_im_accounts WHERE workspace != ''")).rows;
    expect(workspaces).toHaveLength(1);
  });

  it("several accounts in the same workspace stay supported", async () => {
    const db = await store();
    await createImAccount(db, account("a", "T1"));
    await createImAccount(db, account("b", "T1"));
    await createImAccount(db, account("c"));
    expect(await pinImAccountWorkspace(db, "c", "T1")).toEqual({ ok: true });
    expect(await pinImAccountWorkspace(db, "a", "T1")).toEqual({ ok: true });
  });

  it("pre-existing T1+T2 accounts (from before the rule) are both refused at ready", async () => {
    const db = await store();
    for (const [id, ws] of [["a", "T1"], ["b", "T2"]] as const) {
      await db.execute({
        sql: `INSERT INTO gateway_im_accounts (account_id, adapter, provider, workspace, agent_id, agent_name, mode,
                secret_key, config_json, enabled, state, created_at, updated_at)
              VALUES (?, 'slack', 'slack', ?, ?, ?, 'relay', ?, '{}', 1, 'stopped', 1, 1)`,
        args: [id, ws, `a_${id}`, id, `im/${id}/session`],
      });
    }
    expect(await pinImAccountWorkspace(db, "a", "T1")).toEqual({ ok: false, reason: "workspace_conflict" });
    expect(await pinImAccountWorkspace(db, "b", "T2")).toEqual({ ok: false, reason: "workspace_conflict" });
  });
});

describe("send policy subjects", () => {
  it("the policy writer refuses principal:/im: subjects for send and stores nothing; deliver and agent:/* send stay", async () => {
    const db = await store();
    await expect(addImPolicyRule(db, { subject: "principal:p_x", resource: "im:slack/*", action: "send", effect: "deny" }))
      .rejects.toThrow(/for action send/);
    await expect(addImPolicyRule(db, { subject: "im:slack:U1", resource: "im:slack/*", action: "send", effect: "deny" }))
      .rejects.toThrow(/for action send/);
    expect((await db.execute("SELECT COUNT(*) AS n FROM gateway_im_policy")).rows[0]!.n).toBe(0);
    await addImPolicyRule(db, { subject: "principal:p_x", resource: "im:slack/*", action: "deliver", effect: "deny" });
    await addImPolicyRule(db, { subject: "im:slack:U1", resource: "im:slack/*", action: "deliver", effect: "allow" });
    await addImPolicyRule(db, { subject: "agent:nimbus", resource: "im:slack/*", action: "send", effect: "deny" });
    await addImPolicyRule(db, { subject: "*", resource: "im:slack/C1", action: "send", effect: "deny" });
    expect((await db.execute("SELECT COUNT(*) AS n FROM gateway_im_policy")).rows[0]!.n).toBe(4);
  });
});
