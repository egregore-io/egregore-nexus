// @vitest-environment node

import { createClient } from "@libsql/client";
import { describe, expect, it } from "vitest";

import { Kind, Locality, Tier } from "@shared/types";
import { makeDispatch } from "../httpApi/v1/$";
import {
  canonicalDmHistory,
  canonicalOwnerIdentity,
} from "../read/canonical";
import {
  bootstrapGatewayCutoverTestDb,
  seedSharedIdentity,
  seedSharedMessage,
} from "../read/tests/sharedViewTestSchema";
import { getDmHistory } from "./handlers";
import type { ApiDeps, ApiRequest, GatewayCallerIdentity } from "./http";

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

describe("clean-home canonicalOwnerIdentity and Threads DM history", () => {
  it("resolves clean-home h_* admin owner when identities_metadata_v1 is empty, while rejecting admin agents/programs and non-owner humans", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await bootstrapGatewayCutoverTestDb(db);

      // Admin-tier agent and admin-tier system program (even with forged role='owner' metadata)
      // must NEVER count as the human owner.
      await seedSharedIdentity(db, {
        agentId: "a_admin_agent",
        name: "admin-agent",
        tier: "admin",
        metadata: { role: "owner" },
      });
      await seedSharedIdentity(db, {
        agentId: "a_sys_program",
        name: "lens",
        tier: "admin",
        metadata: { role: "owner" },
      });
      // Non-owner human (tier='agent'), human with explicit non-owner role, and disabled human
      // must NEVER count as owner.
      await seedSharedIdentity(db, {
        agentId: "h_guest_agent_tier",
        name: "guest",
        tier: "agent",
      });
      await seedSharedIdentity(db, {
        agentId: "h_viewer_role",
        name: "viewer",
        tier: "admin",
        metadata: { role: "viewer" },
      });
      await db.execute(
        `INSERT INTO _fixture_identities_directory (agent_id, name, tier, status, active_session_id, updated_at)
         VALUES ('h_disabled_owner', 'old-owner', 'admin', 'disabled', NULL, '900')`,
      );

      expect(await canonicalOwnerIdentity(db)).toBeUndefined();

      // Clean-home owner imported from Core into identities_directory_v1 with tier='admin'
      // and NO row in identities_metadata_v1.
      await db.execute(
        `INSERT INTO _fixture_identities_directory (agent_id, name, tier, status, active_session_id, updated_at)
         VALUES ('h_clean_home_owner', 'owner', 'admin', 'active', NULL, '1000')`,
      );
      const cleanOwner = await canonicalOwnerIdentity(db);
      expect(cleanOwner).toMatchObject({
        agentId: "h_clean_home_owner",
        name: "owner",
        tier: "admin",
      });

      // Explicit metadata.role === "owner" takes precedence when present.
      await seedSharedIdentity(db, {
        agentId: "h_explicit_owner",
        name: "Explicit Owner",
        tier: "admin",
        metadata: { role: "owner" },
      });
      const explicitOwner = await canonicalOwnerIdentity(db);
      expect(explicitOwner?.agentId).toBe("h_explicit_owner");
    } finally {
      db.close();
    }
  });

  it("returns undefined cleanly when identities_directory_v1 is absent", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      expect(await canonicalOwnerIdentity(db)).toBeUndefined();
    } finally {
      db.close();
    }
  });

  it("emits explicit fromSelf on clean-home DM history for both local-operator and paired phone owner (reopen recovers reply)", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await bootstrapGatewayCutoverTestDb(db);
      const ownerId = "h_2f94abf325434c0980cc1324f9c14514";
      const peerId = "a_s_3af5874d7fc140a49efaff690a17a49e";

      // Clean home: identities_metadata_v1 is completely empty.
      await db.execute(
        `INSERT INTO _fixture_identities_directory (agent_id, name, tier, status, active_session_id, updated_at)
         VALUES
           ('${ownerId}', 'owner', 'admin', 'active', NULL, '1000'),
           ('${peerId}', 'drill-peer', 'agent', 'active', NULL, '1001')`,
      );

      // 1. Operator sends thread prompt to peer.
      await seedSharedMessage(db, {
        messageId: "m_thread_prompt",
        kind: "dm",
        fromName: "owner",
        fromAgentId: ownerId,
        toName: "drill-peer",
        toAgentId: peerId,
        body: "Please review this section.",
        provenanceJson: JSON.stringify({ from: "owner", kind: "human", locality: "local" }),
        createdAt: 1000,
      });
      // 2. Peer replies while Lens is closed.
      await seedSharedMessage(db, {
        messageId: "m_peer_reply",
        kind: "dm",
        fromName: "drill-peer",
        fromAgentId: peerId,
        toName: "owner",
        toAgentId: ownerId,
        body: "Looks good, one small note.",
        provenanceJson: JSON.stringify({ from: "drill-peer", kind: "agent", locality: "local" }),
        createdAt: 1005,
      });

      const deps = {
        canonicalDb: async () => db,
      } as unknown as ApiDeps;

      for (const caller of [
        makeLocalOperatorCaller("owner"),
        makeOwnerPhoneCaller("owner"),
      ]) {
        const req: ApiRequest = {
          method: "GET",
          path: `/api/v1/dms/${peerId}/history`,
          query: { limit: "50" },
          headers: {},
          caller,
        };
        const res = await getDmHistory({ deps, params: { name: peerId }, req });
        expect(res.status).toBe(200);
        const rows = res.body as Array<{
          messageId: string;
          from: string;
          fromAgentId?: string;
          fromSelf?: boolean;
        }>;
        const byId = new Map(rows.map((r) => [r.messageId, r]));
        expect(byId.get("m_thread_prompt")?.fromSelf).toBe(true);
        expect(byId.get("m_peer_reply")?.fromSelf).toBe(false);
        expect(byId.get("m_peer_reply")?.fromAgentId).toBe(peerId);
      }

      // Agent querying /dms/operator/history also resolves "operator" to the clean-home h_* owner.
      const agentPage = await canonicalDmHistory(db, "operator", "drill-peer", {
        limit: 50,
        callerAgentId: peerId,
      });
      const agentById = new Map(agentPage.rows.map((r) => [r.messageId, r]));
      expect(agentById.get("m_thread_prompt")?.fromSelf).toBe(false);
      expect(agentById.get("m_peer_reply")?.fromSelf).toBe(true);
    } finally {
      db.close();
    }
  });

  it("includes local-program DMs with from_agent_id=NULL via dmName while still rejecting imposters with another agentId", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await bootstrapGatewayCutoverTestDb(db);
      await seedSharedIdentity(db, { agentId: "a_lens_prog", name: "lens", tier: "system" });
      await seedSharedIdentity(db, { agentId: "a_peer_1", name: "drill-peer", tier: "agent" });

      // Local program DM written with from_agent_id = NULL and from_name = 'lens'.
      await seedSharedMessage(db, {
        messageId: "m_sys_dm",
        kind: "dm",
        fromName: "lens",
        fromAgentId: null,
        toName: "drill-peer",
        toAgentId: "a_peer_1",
        body: "System DM without from_agent_id",
        provenanceJson: JSON.stringify({ from: "lens", kind: "system", locality: "local" }),
        createdAt: 2000,
      });
      // Imposter with a DIFFERENT durable agentId reusing the name 'lens' must NOT leak in.
      await seedSharedMessage(db, {
        messageId: "m_imposter_dm",
        kind: "dm",
        fromName: "lens",
        fromAgentId: "a_imposter_other",
        toName: "drill-peer",
        toAgentId: "a_peer_1",
        body: "Imposter DM must not match a_lens_prog",
        provenanceJson: JSON.stringify({ from: "lens", kind: "agent", locality: "local" }),
        createdAt: 2001,
      });

      const page = await canonicalDmHistory(db, "lens", "drill-peer", {
        limit: 50,
        callerAgentId: "a_peer_1",
      });
      expect(page.rows.map((r) => r.messageId)).toEqual(["m_sys_dm"]);
    } finally {
      db.close();
    }
  });

  it("allows authenticated local agents to read their own DM history via local IPC on GET /api/v1/dms/:name/history", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await bootstrapGatewayCutoverTestDb(db);
      const ownerId = "h_clean_ipc_owner";
      const peerId = "a_local_agent_1";
      await db.execute(
        `INSERT INTO _fixture_identities_directory (agent_id, name, tier, status, active_session_id, updated_at)
         VALUES
           ('${ownerId}', 'owner', 'admin', 'active', NULL, '1000'),
           ('${peerId}', 'drill-peer', 'agent', 'active', NULL, '1001')`,
      );
      await seedSharedMessage(db, {
        messageId: "m_owner_to_peer",
        kind: "dm",
        fromName: "owner",
        fromAgentId: ownerId,
        toName: "drill-peer",
        toAgentId: peerId,
        body: "Hello from operator",
        provenanceJson: JSON.stringify({ from: "owner", kind: "human", locality: "local" }),
        createdAt: 3000,
      });
      await seedSharedMessage(db, {
        messageId: "m_peer_to_owner",
        kind: "dm",
        fromName: "drill-peer",
        fromAgentId: peerId,
        toName: "owner",
        toAgentId: ownerId,
        body: "Reply from local agent",
        provenanceJson: JSON.stringify({ from: "drill-peer", kind: "agent", locality: "local" }),
        createdAt: 3001,
      });

      let allowHistoryGrant = true;
      const dispatch = makeDispatch({
        db: async () => db as never,
        canonicalDb: async () => db,
        authMode: "local-operator",
        remoteAddress: "127.0.0.1",
        requireLocalSocket: false,
        verifyLocalIpcToken: async (token: string) => token === "tok_local_ipc",
        checkHubToolGrant: async (agentId, providerId, toolId) => {
          expect(agentId).toBe(peerId);
          expect(providerId).toBe("nexus_bus");
          expect(toolId).toBe("history");
          return allowHistoryGrant
            ? { allowed: true }
            : { allowed: false, reason: "denied_by_policy" };
        },
        resolveLocalClientKey: async (key: string) => {
          if (key !== "ck_local_agent_1") return null;
          return {
            name: "drill-peer",
            project: "default",
            kind: "agent",
            locality: "local",
            tier: "agent",
            agentId: peerId,
            sessionId: "s_local_agent_1",
          };
        },
      });

      const res = await dispatch(
        new Request("http://127.0.0.1:4100/api/v1/dms/operator/history?limit=50", {
          method: "GET",
          headers: {
            "x-nexus-local-ipc-token": "tok_local_ipc",
            "x-nexus-client-key": "ck_local_agent_1",
          },
        }),
      );
      expect(res.status).toBe(200);
      const rows = (await res.json()) as Array<{ messageId: string; fromSelf?: boolean }>;
      expect(rows.map((r) => [r.messageId, r.fromSelf])).toEqual([
        ["m_owner_to_peer", false],
        ["m_peer_to_owner", true],
      ]);

      // MCP Hub bus-read grant denial must still fail closed (403) on /dms/:name/history.
      allowHistoryGrant = false;
      const deniedRes = await dispatch(
        new Request("http://127.0.0.1:4100/api/v1/dms/operator/history?limit=50", {
          method: "GET",
          headers: {
            "x-nexus-local-ipc-token": "tok_local_ipc",
            "x-nexus-client-key": "ck_local_agent_1",
          },
        }),
      );
      expect(deniedRes.status).toBe(403);

      // Tunneled / remote requests must still reject local IPC headers on /dms/:name/history.
      const tunneledDispatch = makeDispatch({
        db: async () => db as never,
        canonicalDb: async () => db,
        authMode: "remote",
        remoteAddress: "tunnel:remote-peer",
        verifyLocalIpcToken: async () => true,
        resolveLocalClientKey: async () => null,
      });
      const tunneledRes = await tunneledDispatch(
        new Request("https://gateway.example/api/v1/dms/operator/history?limit=50", {
          method: "GET",
          headers: {
            "x-nexus-local-ipc-token": "tok_local_ipc",
            "x-nexus-client-key": "ck_local_agent_1",
          },
        }),
      );
      expect(tunneledRes.status).toBe(401);
    } finally {
      db.close();
    }
  });
});
