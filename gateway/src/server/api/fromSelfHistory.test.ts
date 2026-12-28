// @vitest-environment node

import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createClient, type Client } from "@libsql/client";
import { afterEach, describe, expect, it } from "vitest";

import { Kind, Locality, Tier } from "@shared/types";
import { historyRowsToPaneMessages as aguiHistoryToPane } from "../../modules/pane/aguiConversation";
import { historyRowsToPaneMessages as messageHistoryToPane } from "../../modules/pane/messageHistory";
import { migrateGatewayStore } from "../store/migrations";
import { applyGatewayDurableTestSchema, seedTestIdentity, seedTestMessage, seedTestThread } from "../store/tests/durableTestSchema";
import { getDmHistory, getThreadHistory } from "./handlers";
import type { ApiDeps, ApiRequest, GatewayCallerIdentity } from "./http";

const tempDirs: string[] = [];
const openDbs: Client[] = [];

afterEach(async () => {
  while (openDbs.length > 0) {
    openDbs.pop()!.close();
  }
  while (tempDirs.length > 0) {
    await rm(tempDirs.pop()!, { recursive: true, force: true });
  }
});

function makeOwnerPhoneCaller(name: string): GatewayCallerIdentity {
  return {
    id: "owner:dev_phone_1",
    name,
    project: "default",
    kind: Kind.Human,
    locality: Locality.External,
    access: "owner",
    principalId: "owner:dev_phone_1",
    tier: Tier.Admin,
    credentialFacet: "device",
    sessionLocality: "remote",
    sessionId: "dvs_phone_1",
    runtimeId: "dvs_phone_1",
    scopes: ["message:read", "message:send", "thread:read"],
    ownerSession: {
      deviceId: "dev_phone_1",
      sessionId: "dvs_phone_1",
      keyEpoch: 1,
      policyRevision: 1,
      expiresAt: Date.now() + 60_000,
      idleTimeoutMs: 60_000,
      ownerName: name,
    },
  };
}

function makeReq(path: string, caller: GatewayCallerIdentity): ApiRequest {
  return {
    method: "GET",
    path,
    query: {},
    headers: {},
    caller,
  };
}

async function seedHistoryDb() {
  const dir = await mkdtemp(join(tmpdir(), "nexus-t1250-fromself-"));
  tempDirs.push(dir);
  const db = createClient({ url: `file:${join(dir, "gateway.db")}` });
  openDbs.push(db);
  await migrateGatewayStore(db);
  await applyGatewayDurableTestSchema(db);

  const ownerId = "h_owner_main";
  const peerAgentId = "a_triage";
  const collidingAgentId = "a_owner_bot";
  const threadId = "t_nexus_chan";

  await seedTestIdentity(db, { agentId: ownerId, name: "Local Owner", role: "owner", tier: "admin", updatedAt: 1000 });
  await seedTestIdentity(db, { agentId: peerAgentId, name: "triage", owner: "Local Owner", tier: "agent", updatedAt: 1000 });
  await seedTestIdentity(db, { agentId: collidingAgentId, name: "Owner", owner: "Local Owner", tier: "agent", updatedAt: 1000 });
  await seedTestThread(db, { threadId, name: "Nexus", createdAt: 1000, updatedAt: 1000 });

  // DM messages between owner (h_owner_main) and triage (a_triage)
  for (const row of [
    { messageId: "m_dm_self", kind: "dm", fromName: "operator", fromAgentId: ownerId, toName: "triage", toAgentId: peerAgentId, body: "my durable dm", provenanceJson: '{"from":"operator","kind":"human","locality":"local"}', createdAt: 1001 },
    { messageId: "m_dm_agent", kind: "dm", fromName: "triage", fromAgentId: peerAgentId, toName: "operator", toAgentId: ownerId, body: "agent reply", provenanceJson: '{"from":"triage","kind":"agent","locality":"local"}', createdAt: 1002 },
    { messageId: "m_dm_legacy_human", kind: "dm", fromName: "Owner", fromAgentId: null, toName: "triage", toAgentId: peerAgentId, body: "legacy human dm", provenanceJson: '{"from":"Owner","kind":"human","locality":"local"}', createdAt: 1003 },
    { messageId: "m_dm_notif", kind: "dm", fromName: "buildbox-watch", fromAgentId: null, toName: "triage", toAgentId: peerAgentId, body: "Build box alert", provenanceJson: '{"from":"buildbox-watch","kind":"notification","locality":"local"}', createdAt: 1004 },
    { messageId: "m_th_self_renamed", kind: "thread", fromName: "operator", fromAgentId: ownerId, threadId, body: "my post before rename", provenanceJson: '{"from":"operator","kind":"human","locality":"local","thread":"Nexus"}', createdAt: 2001 },
    { messageId: "m_th_triage", kind: "thread", fromName: "triage", fromAgentId: peerAgentId, threadId, body: "triage channel reply", provenanceJson: '{"from":"triage","kind":"agent","locality":"local","thread":"Nexus"}', createdAt: 2002 },
    { messageId: "m_th_colliding_agent", kind: "thread", fromName: "Owner", fromAgentId: collidingAgentId, threadId, body: "agent sharing owner name", provenanceJson: '{"from":"Owner","kind":"agent","locality":"local","thread":"Nexus"}', createdAt: 2003 },
    { messageId: "m_th_notif_owner_id", kind: "thread", fromName: "script-notify", fromAgentId: ownerId, threadId, body: "Script OK: install.sh", provenanceJson: '{"from":"script-notify","kind":"notification","locality":"local","thread":"Nexus"}', createdAt: 2004 },
    { messageId: "m_th_legacy_human", kind: "thread", fromName: "Owner", fromAgentId: null, threadId, body: "legacy thread post by Owner", provenanceJson: '{"from":"Owner","kind":"human","locality":"local","thread":"Nexus"}', createdAt: 2005 },
  ]) {
    await seedTestMessage(db, row);
  }

  const deps: ApiDeps = {
    db: async () => db as unknown as Awaited<ReturnType<ApiDeps["db"]>>,
    canonicalDb: async () => db,
  };

  return { db, deps, ownerId, peerAgentId, collidingAgentId, threadId };
}

describe("explicit fromSelf on DM/thread history and aguiConversation parity", () => {
  it("aguiConversation.historyRowsToPaneMessages respects explicit fromSelf:false and restricts name fallback to human senders", () => {
    const you = { who: "Owner", glyph: "O" };
    const mapped = aguiHistoryToPane(
      [
        { messageId: "m_false_same_name", from: "Owner", fromKind: "human", fromSelf: false, body: "not me", when: 1 },
        { messageId: "m_agent_same_name", from: "Owner", fromKind: "agent", body: "agent with same name", when: 2 },
        { messageId: "m_true_renamed", from: "operator", fromKind: "human", fromSelf: true, body: "me before rename", when: 3 },
        { messageId: "m_legacy_human", from: "owner", fromKind: "human", body: "legacy me", when: 4 },
        { messageId: "m_notif", from: "buildbox-watch", fromKind: "notification", fromSelf: true, body: "disk 95%", when: 5 },
      ],
      you,
    );

    expect(mapped.map((m) => ({ id: m.id, isYou: Boolean(m.isYou), chip: m.chip, hasSystem: Boolean(m.system) }))).toEqual([
      { id: "m_false_same_name", isYou: false, chip: "human", hasSystem: false },
      { id: "m_agent_same_name", isYou: false, chip: "agent", hasSystem: false },
      { id: "m_true_renamed", isYou: true, chip: "you", hasSystem: false },
      { id: "m_legacy_human", isYou: true, chip: "you", hasSystem: false },
      { id: "m_notif", isYou: false, chip: "notification", hasSystem: true },
    ]);
  });

  it("canonical DM history emits explicit fromSelf:false on non-self durable rows while keeping legacy human rows undefined", async () => {
    const { deps } = await seedHistoryDb();
    const caller = makeOwnerPhoneCaller("Owner");

    const res = await getDmHistory({
      deps,
      params: { name: "triage" },
      req: makeReq("/api/v1/dms/triage/history", caller),
    });
    expect(res.status).toBe(200);
    const rows = res.body as Array<{
      messageId: string;
      from: string;
      fromKind?: string;
      fromSelf?: boolean;
      body: string;
    }>;

    const byId = new Map(rows.map((r) => [r.messageId, r]));
    expect(byId.get("m_dm_self")?.fromSelf).toBe(true);
    expect(byId.get("m_dm_agent")?.fromSelf).toBe(false);
    expect(byId.get("m_dm_legacy_human")?.fromSelf).toBeUndefined();
  });

  it("canonical thread history passes callerAgentId, emits explicit fromSelf true/false, and renders consistently in both history mappers", async () => {
    const { deps } = await seedHistoryDb();
    const caller = makeOwnerPhoneCaller("Owner");

    const res = await getThreadHistory({
      deps,
      params: { name: "Nexus" },
      req: makeReq("/api/v1/threads/Nexus/history", caller),
    });
    expect(res.status).toBe(200);
    const rows = res.body as Array<{
      messageId: string;
      from: string;
      fromKind?: string;
      fromSelf?: boolean;
      body: string;
    }>;

    const byId = new Map(rows.map((r) => [r.messageId, r]));
    expect(byId.get("m_th_self_renamed")?.fromSelf).toBe(true);
    expect(byId.get("m_th_triage")?.fromSelf).toBe(false);
    expect(byId.get("m_th_colliding_agent")?.fromSelf).toBe(false);
    expect(byId.get("m_th_notif_owner_id")?.fromSelf).toBe(false);
    expect(byId.get("m_th_legacy_human")?.fromSelf).toBeUndefined();

    const you = { who: "Owner", glyph: "O" };
    const expected = [
      { id: "m_th_self_renamed", isYou: true, chip: "you", hasSystem: false },
      { id: "m_th_triage", isYou: false, chip: "agent", hasSystem: false },
      { id: "m_th_colliding_agent", isYou: false, chip: "agent", hasSystem: false },
      { id: "m_th_notif_owner_id", isYou: false, chip: "notification", hasSystem: true },
      { id: "m_th_legacy_human", isYou: true, chip: "you", hasSystem: false },
    ];
    expect(
      messageHistoryToPane(rows, you).map((m) => ({
        id: m.id,
        isYou: Boolean(m.isYou),
        chip: m.chip,
        hasSystem: Boolean(m.system),
      })),
    ).toEqual(expected);
    expect(
      aguiHistoryToPane(rows, you).map((m) => ({
        id: m.id,
        isYou: Boolean(m.isYou),
        chip: m.chip,
        hasSystem: Boolean(m.system),
      })),
    ).toEqual(expected);
  });

  it("uses the same legacy name fallback in both history mappers", () => {
    const rows = [
      { messageId: "legacy-case", from: "owner", fromKind: "human", body: "legacy row", when: 1 },
      { messageId: "explicit-false", from: "owner", fromKind: "human", fromSelf: false, body: "not self", when: 2 },
      { messageId: "agent-same-name", from: "owner", fromKind: "agent", body: "agent row", when: 3 },
    ];
    const you = { who: "Owner", glyph: "O" };
    const agui = aguiHistoryToPane(rows, you);
    const rest = messageHistoryToPane(rows, you);
    expect(Boolean(agui[0]?.isYou)).toBe(Boolean(rest[0]?.isYou));
    expect(Boolean(agui[0]?.isYou)).toBe(true);
    expect(Boolean(agui[1]?.isYou)).toBe(false);
    expect(Boolean(rest[1]?.isYou)).toBe(false);
    expect(Boolean(agui[2]?.isYou)).toBe(false);
    expect(Boolean(rest[2]?.isYou)).toBe(false);
  });
});
