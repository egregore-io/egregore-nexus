import { createClient, type Client } from "@libsql/client";
import { afterEach, beforeEach, describe, expect, it } from "vitest";

import { migrateGatewayStore } from "@server/store/migrations";
import { applyGatewayDurableTestSchema } from "@server/store/tests/durableTestSchema";
import {
  accountForImUser,
  createImAccount,
  deleteImAccount,
  getImAccount,
  listImAccounts,
  personalAccountForAgent,
  relayAccountFor,
  setImAccountEnabled,
  setImAccountState,
} from "./accounts";
import { imIdentityLink, linkImIdentity, listImIdentityLinks, unlinkImIdentity } from "./identityLinks";
import { decideInboundRoute, localImTraffic } from "./inbound";
import { pruneTransportIngress, TRANSPORT_INGRESS_WINDOW_MS } from "./ingressWindow";
import { resolveSendingAccount } from "./outboundRouting";
import {
  addImPolicyRule,
  decideDmPolicy,
  evaluateImPolicy,
  listImPolicyRules,
  removeImPolicyRule,
  type ImDmPolicyEvent,
} from "./policy";
import { bindingsForChat, getImRoom, ImRoomBindingConflictError, ImRoomConflictError, listImRooms, mapImRoom, unmapImRoom } from "./rooms";

let db: Client;
beforeEach(async () => {
  db = createClient({ url: ":memory:" });
  await migrateGatewayStore(db);
  await applyGatewayDurableTestSchema(db);
});
afterEach(() => db.close());

const dmEvent = (over: Partial<ImDmPolicyEvent["sender"]> = {}): ImDmPolicyEvent => ({
  provider: "slack",
  accountId: "acct_nimbus",
  chatId: "D1",
  sender: { principalId: "x_owner", imUserId: "U_OWNER", ...over },
  textLength: 5,
});

describe("im_accounts repository", () => {
  it("creates, reads, enables, sets state and deletes; the secret is only a store key", async () => {
    const account = await createImAccount(db, {
      accountId: "acct_nimbus", adapter: "slack", provider: "slack", workspace: "T1",
      agentId: "a_nimbus", agentName: "nimbus", imUserId: "U_NIMBUS", config: { region: "eu" },
    }, 100);
    expect(account).toMatchObject({
      accountId: "acct_nimbus", mode: "personal", enabled: false, state: "stopped",
      secretKey: "im/acct_nimbus/session", config: { region: "eu" }, workspace: "T1",
    });
    await setImAccountEnabled(db, "acct_nimbus", true, 200);
    await setImAccountState(db, "acct_nimbus", "needs_auth", "keyring_locked", 300);
    expect(await getImAccount(db, "acct_nimbus")).toMatchObject({
      enabled: true, enabledAt: 200, state: "needs_auth", stateReason: "keyring_locked", updatedAt: 300,
    });
    await setImAccountEnabled(db, "acct_nimbus", false, 400);
    expect((await getImAccount(db, "acct_nimbus"))?.enabledAt).toBe(200);
    expect((await accountForImUser(db, "slack", "U_NIMBUS"))?.accountId).toBe("acct_nimbus");
    expect(await listImAccounts(db, { provider: "matrix" })).toEqual([]);
    expect(await deleteImAccount(db, "acct_nimbus")).toBe(true);
    expect(await getImAccount(db, "acct_nimbus")).toBeUndefined();
  });

  it("allows one account per agent per provider workspace and finds personal and relay accounts", async () => {
    await createImAccount(db, { accountId: "acct_nimbus", adapter: "slack", provider: "slack", workspace: "T1", agentId: "a_nimbus", agentName: "nimbus" });
    await expect(createImAccount(db, { adapter: "slack", provider: "slack", workspace: "T1", agentId: "a_nimbus", agentName: "nimbus" }))
      .rejects.toThrow(/UNIQUE/);
    await createImAccount(db, { accountId: "acct_relay", adapter: "slack", provider: "slack", workspace: "T1", agentId: "relay", agentName: "relay", mode: "relay" });
    expect((await personalAccountForAgent(db, "slack", "a_nimbus", "T1"))?.accountId).toBe("acct_nimbus");
    expect(await personalAccountForAgent(db, "slack", "a_nimbus", "T2")).toBeUndefined();
    expect((await relayAccountFor(db, "slack", "T1"))?.accountId).toBe("acct_relay");
    await expect(createImAccount(db, { adapter: "slack", provider: "slack", agentId: "x", agentName: "x", mode: "bot" as never }))
      .rejects.toThrow(/mode/);
  });
});

describe("im_rooms repository", () => {
  it("maps a room to a thread with its shared lane binding, refuses a silent remap, and unmaps both", async () => {
    await mapImRoom(db, { provider: "slack", workspace: "T1", roomId: "C1", threadName: "design", createdBy: "operator" }, 5);
    expect(await getImRoom(db, "slack", "C1")).toMatchObject({ threadName: "design", direction: "both", workspace: "T1" });
    expect(await bindingsForChat(db, "slack", "C1")).toEqual([
      { provider: "slack", externalChatId: "C1", laneKind: "thread", laneName: "design", accountId: "" },
    ]);
    await mapImRoom(db, { provider: "slack", roomId: "C1", threadName: "design", direction: "in", createdBy: "operator" });
    expect((await getImRoom(db, "slack", "C1"))?.direction).toBe("in");
    await expect(mapImRoom(db, { provider: "slack", roomId: "C1", threadName: "other", createdBy: "operator" }))
      .rejects.toBeInstanceOf(ImRoomConflictError);
    expect(await listImRooms(db, "slack")).toHaveLength(1);
    expect(await unmapImRoom(db, "slack", "C1")).toBe(true);
    expect(await bindingsForChat(db, "slack", "C1")).toEqual([]);
  });
});

describe("im_identity_links repository", () => {
  it("refuses to map a room whose chat keeps a legacy binding, leaving both tables unchanged", async () => {
    await db.batch([
      "INSERT INTO gateway_transport_lane_bindings VALUES ('slack','C_old','thread','old-thread',1,'')",
      "INSERT INTO gateway_transport_lane_bindings VALUES ('slack','D_old','dm','x_person',1,'')",
    ], "write");
    const snapshot = async () => ({
      rooms: (await db.execute("SELECT * FROM gateway_im_rooms ORDER BY room_id")).rows.map((r) => ({ ...r })),
      lanes: (await db.execute("SELECT * FROM gateway_transport_lane_bindings ORDER BY external_chat_id")).rows.map((r) => ({ ...r })),
    });
    const before = await snapshot();
    await expect(mapImRoom(db, { provider: "slack", roomId: "C_old", threadName: "new-thread", createdBy: "op" }))
      .rejects.toBeInstanceOf(ImRoomBindingConflictError);
    await expect(mapImRoom(db, { provider: "slack", roomId: "D_old", threadName: "new-thread", createdBy: "op" }))
      .rejects.toBeInstanceOf(ImRoomBindingConflictError);
    expect(await snapshot()).toEqual(before);
    // Mapping to the thread the legacy binding already names is fine (idempotent).
    await expect(mapImRoom(db, { provider: "slack", roomId: "C_old", threadName: "old-thread", createdBy: "op" }))
      .resolves.toMatchObject({ threadName: "old-thread" });
  });

  it("rolls back the room row when the in-transaction guard fails", async () => {
    // Simulate a binding that appears between the pre-check and the batch: a trigger rewrites
    // the shared binding to another lane right after the INSERT OR IGNORE.
    await db.execute(`CREATE TRIGGER im_test_race AFTER INSERT ON gateway_im_rooms BEGIN
      INSERT OR REPLACE INTO gateway_transport_lane_bindings VALUES (NEW.provider, NEW.room_id, 'dm', 'x_race', 1, '');
    END`);
    try {
      await expect(mapImRoom(db, { provider: "slack", roomId: "C_race", threadName: "t", createdBy: "op" })).rejects.toThrow();
      expect((await db.execute("SELECT COUNT(*) AS n FROM gateway_im_rooms WHERE room_id = 'C_race'")).rows[0]?.n).toBe(0);
      expect((await db.execute("SELECT COUNT(*) AS n FROM gateway_transport_lane_bindings WHERE external_chat_id = 'C_race'")).rows[0]?.n).toBe(0);
    } finally {
      await db.execute("DROP TRIGGER IF EXISTS im_test_race");
    }
  });

  it("links an IM user to an existing local principal only", async () => {
    await expect(linkImIdentity(db, { provider: "slack", imUserId: "U_OWNER", principalId: "h_missing", linkedBy: "op" }))
      .rejects.toThrow(/unknown principal/);
    await db.execute("INSERT INTO gateway_principals VALUES ('h_owner','local.human','admin',1)");
    await linkImIdentity(db, { provider: "slack", imUserId: "U_OWNER", principalId: "h_owner", linkedBy: "op" }, 7);
    expect(await imIdentityLink(db, "slack", "U_OWNER")).toEqual({
      provider: "slack", imUserId: "U_OWNER", principalId: "h_owner", linkedBy: "op", createdAt: 7,
    });
    expect(await listImIdentityLinks(db)).toHaveLength(1);
    expect(await unlinkImIdentity(db, "slack", "U_OWNER")).toBe(true);
  });
});

describe("im_policy rules and the default DM decision", () => {
  it("prefix-matches resources, scopes by account, and lets deny win", async () => {
    await addImPolicyRule(db, { ruleId: "r1", subject: "*", resource: "im:slack/*", action: "deliver", effect: "allow" });
    await addImPolicyRule(db, { ruleId: "r2", accountId: "acct_indigo", subject: "im:slack:U_OWNER", resource: "im:slack/dm", action: "deliver", effect: "deny" });
    const query = { subjects: ["im:slack:U_OWNER"], resource: "im:slack/dm", action: "deliver" as const };
    expect(await evaluateImPolicy(db, { ...query, accountId: "acct_nimbus" })).toBe("allow");
    expect(await evaluateImPolicy(db, { ...query, accountId: "acct_indigo" })).toBe("deny");
    expect(await evaluateImPolicy(db, { ...query, resource: "im:matrix/dm" })).toBeUndefined();
    expect(await evaluateImPolicy(db, { ...query, action: "send" })).toBeUndefined();
    expect((await listImPolicyRules(db)).map((rule) => rule.ruleId)).toEqual(["r1", "r2"]);
    expect(await removeImPolicyRule(db, "r1")).toBe(true);
    await expect(addImPolicyRule(db, { subject: "root", resource: "im:slack/dm", action: "deliver", effect: "allow" }))
      .rejects.toThrow(/subject/);
  });

  it("denies DMs by default and allows after one rule, including via a linked principal", async () => {
    expect(await decideDmPolicy(db, dmEvent())).toEqual({ decision: "deny", source: "default" });
    await addImPolicyRule(db, { subject: "principal:h_owner", resource: "im:slack/dm", action: "deliver", effect: "allow" });
    expect(await decideDmPolicy(db, dmEvent())).toEqual({ decision: "deny", source: "default" });
    expect(await decideDmPolicy(db, dmEvent({ linkedPrincipalId: "h_owner" }))).toEqual({ decision: "allow", source: "rule" });
  });

  it("seam: the dm_policy hook can allow without a rule, narrow an allow, never beat a deny rule, and fails closed", async () => {
    expect(await decideDmPolicy(db, dmEvent(), async () => "allow")).toEqual({ decision: "allow", source: "hook" });
    expect(await decideDmPolicy(db, dmEvent(), async () => undefined)).toEqual({ decision: "deny", source: "default" });
    expect(await decideDmPolicy(db, dmEvent(), async () => { throw new Error("hook down"); }))
      .toEqual({ decision: "deny", source: "hook_failed" });
    expect(await decideDmPolicy(db, dmEvent(), async () => "maybe" as never)).toEqual({ decision: "deny", source: "hook_failed" });
    await addImPolicyRule(db, { ruleId: "allow", subject: "im:slack:U_OWNER", resource: "im:slack/dm", action: "deliver", effect: "allow" });
    let seen: unknown;
    expect(await decideDmPolicy(db, dmEvent(), async (_event, context) => { seen = context.ruleDecision; return "deny"; }))
      .toEqual({ decision: "deny", source: "hook" });
    expect(seen).toBe("allow");
    await addImPolicyRule(db, { subject: "im:slack:U_OWNER", resource: "im:slack/dm", action: "deliver", effect: "deny" });
    expect(await decideDmPolicy(db, dmEvent(), async () => "allow")).toEqual({ decision: "deny", source: "rule" });
  });
});

describe("inbound classification", () => {
  it("identifies self, sibling and own-echo traffic", async () => {
    await createImAccount(db, { accountId: "acct_nimbus", adapter: "slack", provider: "slack", agentId: "a_nimbus", agentName: "nimbus", imUserId: "U_NIMBUS" });
    await createImAccount(db, { accountId: "acct_indigo", adapter: "slack", provider: "slack", agentId: "a_indigo", agentName: "indigo", imUserId: "U_INDIGO" });
    await db.execute(`INSERT INTO gateway_transport_outbox (obligation_id, message_id, provider, external_chat_id, lane_kind,
      lane_name, text, state, external_message_id, created_at) VALUES ('ob','m','slack','C1','thread','t','x','delivered','C1:111',1)`);
    const base = { provider: "slack", accountId: "acct_nimbus", imMessageId: "C1:999" };
    expect(await localImTraffic(db, { ...base, imUserId: "U_NIMBUS" })).toBe("im.self");
    expect(await localImTraffic(db, { ...base, imUserId: "U_INDIGO" })).toBe("im.sibling");
    expect(await localImTraffic(db, { ...base, imUserId: "U_OWNER", imMessageId: "C1:111" })).toBe("im.own_echo");
    expect(await localImTraffic(db, { ...base, imUserId: "U_OWNER" })).toBeUndefined();
  });

  it("ignores unmapped channels, honours outbound-only rooms, and binds an allowed DM per account", async () => {
    const input = { provider: "slack", accountId: "acct_nimbus", imUserId: "U_OWNER", principalId: "x_owner", textLength: 3 };
    expect(await decideInboundRoute(db, { ...input, chatId: "C_new", roomKind: "channel" }))
      .toEqual({ action: "drop", code: "im.unmapped" });
    await mapImRoom(db, { provider: "slack", roomId: "C_out", threadName: "news", direction: "out", createdBy: "op" });
    expect(await decideInboundRoute(db, { ...input, chatId: "C_out" })).toEqual({ action: "drop", code: "im.room_outbound_only" });
    expect(await decideInboundRoute(db, { ...input, chatId: "D1" })).toEqual({ action: "drop", code: "im.dm_denied" });
    expect(await bindingsForChat(db, "slack", "D1")).toEqual([]);
    const allowed = await decideInboundRoute(db, { ...input, chatId: "D1" }, { dmPolicy: async () => "allow" });
    expect(allowed).toEqual({ action: "deliver", lane: {
      provider: "slack", externalChatId: "D1", laneKind: "dm", laneName: "x_owner", accountId: "acct_nimbus",
    } });
  });
});

describe("outbound account resolution", () => {
  it("keeps the legacy route without accounts, falls back to a relay, and skips inbound-only rooms", async () => {
    const input = { provider: "slack", externalChatId: "C1", laneKind: "thread" as const, bindingAccountId: "", fromAgentId: "a_ben" };
    expect(await resolveSendingAccount(db, input)).toEqual({ kind: "send", accountId: "" });
    await createImAccount(db, { accountId: "acct_relay", adapter: "slack", provider: "slack", agentId: "relay", agentName: "relay", mode: "relay" });
    expect(await resolveSendingAccount(db, input)).toEqual({ kind: "send", accountId: "acct_relay" });
    await mapImRoom(db, { provider: "slack", roomId: "C1", threadName: "design", direction: "in", createdBy: "op" });
    expect(await resolveSendingAccount(db, input)).toEqual({ kind: "skip", code: "im.room_inbound_only" });
  });
});

describe("ingress dedupe window", () => {
  it("prunes dedupe keys older than seven days only", async () => {
    const now = 10 * TRANSPORT_INGRESS_WINDOW_MS;
    await db.execute({ sql: "INSERT INTO gateway_transport_ingress VALUES ('slack','old',?)", args: [now - TRANSPORT_INGRESS_WINDOW_MS - 1] });
    await db.execute({ sql: "INSERT INTO gateway_transport_ingress VALUES ('slack','new',?)", args: [now - 1] });
    expect(await pruneTransportIngress(db, now)).toBe(1);
    expect((await db.execute("SELECT ingress_id FROM gateway_transport_ingress")).rows).toMatchObject([{ ingress_id: "new" }]);
  });
});
