import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createClient } from "@libsql/client";
import { describe, expect, it } from "vitest";

import { Kind, Locality, Tier } from "@shared/types";
import { historyRowsToPaneMessages } from "../../modules/pane/messageHistory";
import { messageToAguiEvents } from "../agui/mapMessage";
import { createGatewayNowStore } from "../now/nowStore.mjs";
import { canonicalMessagesForTargetAfter } from "../messagePost/readView";
import { applyCanonicalProjection } from "../projection/apply";
import { canonicalMembers } from "../read/canonical";
import { migrateGatewayStore } from "../store/migrations";
import { getDmHistory } from "./handlers";
import type { ApiDeps, ApiRequest, GatewayCallerIdentity } from "./http";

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
    scopes: ["message:read", "message:send"],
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

function makeLocalOperatorCaller(name: string): GatewayCallerIdentity {
  return {
    id: "local-operator",
    name,
    project: "default",
    kind: Kind.Human,
    locality: Locality.Local,
    tier: Tier.Admin,
    sessionId: "local-operator",
    runtimeId: "local-operator",
    scopes: ["message:read", "message:send"],
  };
}

function makeNonOwnerDeviceCaller(agentId: string): GatewayCallerIdentity {
  return {
    id: "device:dev_tablet_1",
    name: "Tablet",
    project: "default",
    kind: Kind.Human,
    locality: Locality.External,
    access: "device",
    principalId: "device:dev_tablet_1",
    tier: Tier.Agent,
    credentialFacet: "device",
    sessionLocality: "remote",
    sessionId: "dvs_tablet_1",
    runtimeId: "dvs_tablet_1",
    scopes: ["message:read"],
    devicePrincipal: {
      deviceId: "dev_tablet_1",
      sessionId: "dvs_tablet_1",
      keyEpoch: 1,
      policyRevision: 1,
      grantRevision: 1,
      operateExpiresAt: null,
      expiresAt: Date.now() + 60_000,
      idleTimeoutMs: 60_000,
      scopes: new Set(["read"]),
      resources: {
        agentIds: [agentId],
        threadIds: [],
        projectIds: [],
        operateActions: [],
        denyAgentIds: [],
        denyThreadIds: [],
      },
    },
  };
}

function makeReq(caller: GatewayCallerIdentity): ApiRequest {
  return {
    method: "GET",
    path: "/api/v1/dms/trisha/history",
    query: { limit: "50" },
    headers: {},
    caller,
  };
}

describe("T-1203: durable human identity for phone owner DM history and live tail", () => {
  it("keeps owner DMs and agent replies in one conversation across operator replies, legacy rows, and renames without leaking owner into members", async () => {
    const dir = await mkdtemp(join(tmpdir(), "nexus-t1203-dm-"));
    const db = createClient({ url: `file:${join(dir, "gateway.db")}` });
    try {
      await migrateGatewayStore(db);

    const ownerId = "h_owner_earl_001";
    const trishaId = "a_trisha_001";

    // Project agent trisha first.
    await applyCanonicalProjection(db, {
      version: 1,
      daemonEpoch: "boot_1",
      seq: 1,
      eventId: "evt_trisha_id",
      kind: "identity.upserted",
      occurredAt: 100,
      payload: {
        agentId: trishaId,
        name: "trisha",
        kind: "local.agent",
        project: "default",
        tier: "agent",
      },
    });
    await applyCanonicalProjection(db, {
      version: 1,
      daemonEpoch: "boot_1",
      seq: 2,
      eventId: "evt_trisha_rt",
      kind: "runtime.upserted",
      occurredAt: 101,
      payload: {
        runtimeId: "s_trisha_1",
        sessionId: "s_trisha_1",
        agentId: trishaId,
        kind: "local.agent",
        presence: "online",
        active: true,
        startedAt: 101,
      },
    });

    // Legacy pre-upgrade rows (from_agent_id=NULL / to_name='operator', to_agent_id=NULL).
    await db.batch([
      {
        sql: `INSERT INTO bus_messages
          (message_id, kind, from_name, from_agent_id, to_name, to_agent_id, body, provenance_json, created_at)
          VALUES (?, 'dm', 'Earl Tan', NULL, 'trisha', ?, 'legacy phone hi', ?, 200)`,
        args: [
          "m_legacy_out",
          trishaId,
          JSON.stringify({ from: "Earl Tan", kind: "human", locality: "external", access: "owner" }),
        ],
      },
      {
        sql: `INSERT INTO bus_messages
          (message_id, kind, from_name, from_agent_id, to_name, to_agent_id, body, provenance_json, created_at)
          VALUES (?, 'dm', 'trisha', ?, 'operator', NULL, 'legacy reply to operator', ?, 201)`,
        args: [
          "m_legacy_reply",
          trishaId,
          JSON.stringify({ from: "trisha", kind: "agent", locality: "local" }),
        ],
      },
    ], "write");

    // Project durable human owner identity (this also backfills legacy owner/operator DM rows).
    await applyCanonicalProjection(db, {
      version: 1,
      daemonEpoch: "boot_1",
      seq: 3,
      eventId: "evt_owner_id_1",
      kind: "identity.upserted",
      occurredAt: 250,
      payload: {
        agentId: ownerId,
        name: "Earl Tan",
        kind: "local.human",
        project: "default",
        role: "owner",
        tier: "admin",
      },
    });

    // Durable rows before rename (reply sent to `operator` carries durable to_agent_id=h_...).
    await db.batch([
      {
        sql: `INSERT INTO bus_messages
          (message_id, kind, from_name, from_agent_id, to_name, to_agent_id, body, provenance_json, created_at)
          VALUES (?, 'dm', 'Earl Tan', ?, 'trisha', ?, 'durable phone hi', ?, 300)`,
        args: [
          "m_dur_out",
          ownerId,
          trishaId,
          JSON.stringify({ from: "Earl Tan", kind: "human", locality: "external", access: "owner" }),
        ],
      },
      {
        sql: `INSERT INTO bus_messages
          (message_id, kind, from_name, from_agent_id, to_name, to_agent_id, body, provenance_json, created_at)
          VALUES (?, 'dm', 'trisha', ?, 'operator', ?, 'durable reply to operator', ?, 301)`,
        args: [
          "m_dur_reply",
          trishaId,
          ownerId,
          JSON.stringify({ from: "trisha", kind: "agent", locality: "local" }),
        ],
      },
    ], "write");

    // Owner renames themselves from "Earl Tan" to "Earl"; durable id stays `h_owner_earl_001`.
    await applyCanonicalProjection(db, {
      version: 1,
      daemonEpoch: "boot_1",
      seq: 4,
      eventId: "evt_owner_rename",
      kind: "identity.upserted",
      occurredAt: 350,
      payload: {
        agentId: ownerId,
        name: "Earl",
        kind: "local.human",
        project: "default",
        role: "owner",
        tier: "admin",
      },
    });

    await db.batch([
      {
        sql: `INSERT INTO bus_messages
          (message_id, kind, from_name, from_agent_id, to_name, to_agent_id, body, provenance_json, created_at)
          VALUES (?, 'dm', 'Earl', ?, 'trisha', ?, 'post-rename phone hi', ?, 400)`,
        args: [
          "m_post_out",
          ownerId,
          trishaId,
          JSON.stringify({ from: "Earl", kind: "human", locality: "external", access: "owner" }),
        ],
      },
      {
        sql: `INSERT INTO bus_messages
          (message_id, kind, from_name, from_agent_id, to_name, to_agent_id, body, provenance_json, created_at)
          VALUES (?, 'dm', 'trisha', ?, 'Earl', ?, 'post-rename reply to Earl', ?, 401)`,
        args: [
          "m_post_reply",
          trishaId,
          ownerId,
          JSON.stringify({ from: "trisha", kind: "agent", locality: "local" }),
        ],
      },
    ], "write");

    // 1. Human owner must NOT leak into canonicalMembers or NowStore.getMembers.
    const dbMembers = await canonicalMembers(db, { includeOffline: true });
    expect(dbMembers.map((m) => m.agentId)).toEqual([trishaId]);

    const nowStore = createGatewayNowStore();
    nowStore.upsertIdentity(
      { agentId: trishaId, name: "trisha", kind: "local.agent", project: "default", tier: "agent" },
      100,
    );
    nowStore.upsertIdentity(
      { agentId: ownerId, name: "Earl", kind: "local.human", project: "default", role: "owner", tier: "admin" },
      350,
    );
    nowStore.markHydrated(true);
    expect(nowStore.getMembers({ includeOffline: true }).map((m) => m.agentId)).toEqual([trishaId]);

    // 2. Phone owner passkey caller sees ALL 6 messages (legacy + durable + post-rename).
    const deps = { canonicalDb: async () => db } as unknown as ApiDeps;
    const phoneRes = await getDmHistory({
      deps,
      params: { name: "trisha" },
      req: makeReq(makeOwnerPhoneCaller("Earl")),
    });
    expect(phoneRes.status).toBe(200);
    const phoneRows = phoneRes.body as Array<{
      messageId: string;
      from: string;
      fromKind?: string;
      fromSelf?: boolean;
      body: string;
      when?: number;
    }>;
    expect(phoneRows.map((r) => r.messageId)).toEqual([
      "m_legacy_out",
      "m_legacy_reply",
      "m_dur_out",
      "m_dur_reply",
      "m_post_out",
      "m_post_reply",
    ]);

    // Pre-rename outgoing messages still render as `isYou: true` in the web console.
    const paneRows = historyRowsToPaneMessages(phoneRows, { who: "Earl", glyph: "E" });
    expect(paneRows.map((r) => ({ id: r.id, isYou: Boolean(r.isYou), chip: r.chip }))).toEqual([
      { id: "m_legacy_out", isYou: true, chip: "you" },
      { id: "m_legacy_reply", isYou: false, chip: "agent" },
      { id: "m_dur_out", isYou: true, chip: "you" },
      { id: "m_dur_reply", isYou: false, chip: "agent" },
      { id: "m_post_out", isYou: true, chip: "you" },
      { id: "m_post_reply", isYou: false, chip: "agent" },
    ]);

    // 3. Local operator on desktop (even with OS username) sees the exact same 6 messages.
    const localRes = await getDmHistory({
      deps,
      params: { name: "trisha" },
      req: makeReq(makeLocalOperatorCaller("earldennison")),
    });
    expect(localRes.status).toBe(200);
    expect((localRes.body as Array<{ messageId: string }>).map((r) => r.messageId)).toEqual([
      "m_legacy_out",
      "m_legacy_reply",
      "m_dur_out",
      "m_dur_reply",
      "m_post_out",
      "m_post_reply",
    ]);

    // 4. Negative security control: non-owner paired device must NOT see the owner's private DMs.
    const deviceRes = await getDmHistory({
      deps,
      params: { name: "trisha" },
      req: makeReq(makeNonOwnerDeviceCaller(trishaId)),
    });
    expect(deviceRes.status).toBe(200);
    expect(deviceRes.body).toEqual([]);

    // 5. Live DM tail (readView) delivers agent replies addressed to `operator` (to_agent_id=h_...).
    const tailed = await canonicalMessagesForTargetAfter(
      db,
      { verb: "dm", name: "trisha", agentId: trishaId },
      { after: 299, selfName: "Earl", selfAgentId: ownerId } as Parameters<typeof canonicalMessagesForTargetAfter>[2],
    );
    expect(tailed.map((m) => m.id)).toEqual([
      "m_dur_out",
      "m_dur_reply",
      "m_post_out",
      "m_post_reply",
    ]);

    // Live AG-UI mapping marks pre-rename owner outgoing messages as role="user" via durable id.
    const durOutEvents = (messageToAguiEvents as (msg: unknown, selfName?: string, selfAgentId?: string) => Array<{ role?: string }>)(
      tailed[0],
      "Earl",
      ownerId,
    );
    expect(durOutEvents[0]?.role).toBe("user");
    const durReplyEvents = (messageToAguiEvents as (msg: unknown, selfName?: string, selfAgentId?: string) => Array<{ role?: string }>)(
      tailed[1],
      "Earl",
      ownerId,
    );
      expect(durReplyEvents[0]?.role).toBe("assistant");
    } finally {
      db.close();
      await rm(dir, { recursive: true, force: true });
    }
  });
});
