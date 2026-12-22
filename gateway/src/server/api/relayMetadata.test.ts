import { createClient } from "@libsql/client";
import { describe, expect, it } from "vitest";

import { COMMAND_KINDS } from "@server/command/ingress";
import { migrateGatewayStore } from "@server/store/migrations";
import { insertCanonicalMessage } from "@server/store/repos/messages";
import { Kind, Tier } from "@shared/types";
import type { ReadDb } from "@drizzle/client";

import {
  handle,
  type ApiDeps,
  type ApiRequest,
} from "./router";
import type {
  CommandIntentSender,
  GatewayCallerIdentity,
} from "./http";

const API_KEY = "t1734-test-key";

const OPERATOR_CALLER: GatewayCallerIdentity = {
  name: "Operator User",
  project: "default",
  sessionId: "s_owner",
  runtimeId: "s_owner",
  agentId: "h_owner",
  clientKey: "ck_owner",
  kind: Kind.Human,
  tier: Tier.Admin,
  credentialFacet: "human",
  scopes: ["admin:*"],
};

const VALID_RELAY = {
  source: "action-board" as const,
  thread: "D-118/TH-617",
  author: "Operator User",
};

const VALID_VOICE_CONTEXT = {
  before: "Let's ",
  selection: "",
  after: "",
  cue: "sorry" as const,
};

interface SubmittedCommand {
  kind: string;
  req: unknown;
  caller: unknown;
}

async function makeHarness() {
  const db = createClient({ url: ":memory:" });
  await migrateGatewayStore(db);
  await db.execute({
    sql: `INSERT INTO identities (agent_id, name, role, tier, metadata_json, updated_at)
          VALUES ('h_owner', 'Operator User', 'human', 'admin', '{"kind":"human"}', 100),
                 ('a_kernel', 'kernel', 'agent', 'agent', '{"kind":"agent"}', 100)`,
    args: [],
  });

  const submitted: SubmittedCommand[] = [];
  let seq = 0;

  const commands: CommandIntentSender = {
    submit: async <T>(kind: string, req: unknown, caller?: unknown): Promise<T> => {
      submitted.push({ kind, req, caller });
      const body = req as {
        to: { verb: string; name?: string; agentId?: string; thread?: string };
        body: string;
        summary?: string;
        metadata?: Record<string, unknown>;
      };
      const messageId = `m_t1734_${++seq}`;
      const isDm = body.to.verb === "dm";
      await insertCanonicalMessage(db, {
        messageId,
        kind: isDm ? "dm" : "thread",
        fromName: OPERATOR_CALLER.name,
        fromAgentId: OPERATOR_CALLER.agentId,
        toName: isDm ? (body.to.name ?? "kernel") : (body.to.thread ?? "design"),
        toAgentId: isDm ? (body.to.agentId ?? "a_kernel") : undefined,
        summary: body.summary,
        body: body.body,
        provenance: {
          from: OPERATOR_CALLER.name,
          kind: Kind.Human,
          locality: "local",
        },
        createdAt: 1_700_000_000_000 + seq,
        metadata: body.metadata,
      });
      return { messageId, fanout: 1 } as T;
    },
  };

  const deps: ApiDeps = {
    db: async () => ({}) as unknown as ReadDb,
    canonicalDb: async () => db,
    commands,
  };

  const request = (opts: {
    method: ApiRequest["method"];
    path: string;
    body?: unknown;
    query?: Record<string, string>;
  }): ApiRequest => ({
    method: opts.method,
    path: opts.path,
    query: opts.query ?? {},
    headers: { authorization: `Bearer ${API_KEY}` },
    body: opts.body,
    caller: OPERATOR_CALLER,
  });

  return { db, deps, submitted, request };
}

describe("message metadata.relay and voice round-trip", () => {
  it("preserves metadata.relay through POST /api/v1/messages, DM history, general history, and GET /api/v1/messages/:id", async () => {
    const { deps, submitted, request } = await makeHarness();
    const envelope = JSON.stringify({
      type: "message-thread",
      source: "action-board",
      payload: { discussionRef: "D-118/TH-617", body: "Please check this." },
    });

    const sendRes = await handle(
      request({
        method: "POST",
        path: "/api/v1/messages",
        body: {
          to: { verb: "dm", agentId: "a_kernel", name: "kernel" },
          body: envelope,
          metadata: { relay: VALID_RELAY },
        },
      }),
      deps,
    );
    expect(sendRes.status).toBe(201);
    const { messageId } = sendRes.body as { messageId: string };
    expect(submitted).toHaveLength(1);
    expect(submitted[0]?.kind).toBe(COMMAND_KINDS.messagePostSend);
    expect((submitted[0]?.req as { metadata?: unknown }).metadata).toEqual({
      relay: VALID_RELAY,
    });

    const dmHistoryRes = await handle(
      request({
        method: "GET",
        path: "/api/v1/dms/kernel/history",
      }),
      deps,
    );
    expect(dmHistoryRes.status).toBe(200);
    const dmRows = dmHistoryRes.body as Array<Record<string, unknown>>;
    expect(dmRows).toHaveLength(1);
    expect(dmRows[0]).toMatchObject({
      messageId,
      body: envelope,
      metadata: { relay: VALID_RELAY },
    });

    const genericHistoryRes = await handle(
      request({
        method: "GET",
        path: "/api/v1/history",
        query: { with: "kernel" },
      }),
      deps,
    );
    expect(genericHistoryRes.status).toBe(200);
    const genericRows = genericHistoryRes.body as Array<Record<string, unknown>>;
    expect(genericRows).toHaveLength(1);
    expect(genericRows[0]).toMatchObject({
      messageId,
      body: envelope,
      metadata: { relay: VALID_RELAY },
    });

    const getRes = await handle(
      request({
        method: "GET",
        path: `/api/v1/messages/${messageId}`,
      }),
      deps,
    );
    expect(getRes.status).toBe(200);
    expect(getRes.body).toMatchObject({
      id: messageId,
      body: envelope,
      relay: VALID_RELAY,
      metadata: { relay: VALID_RELAY },
    });
  });

  it("preserves voice metadata both standalone and alongside metadata.relay", async () => {
    const { deps, request } = await makeHarness();

    const voiceOnly = await handle(
      request({
        method: "POST",
        path: "/api/v1/messages",
        body: {
          to: { verb: "dm", name: "kernel" },
          body: "Dictated DM",
          metadata: { origin: "voice", voiceContext: VALID_VOICE_CONTEXT },
        },
      }),
      deps,
    );
    expect(voiceOnly.status).toBe(201);
    const voiceId = (voiceOnly.body as { messageId: string }).messageId;

    const combined = await handle(
      request({
        method: "POST",
        path: "/api/v1/messages",
        body: {
          to: { verb: "dm", name: "kernel" },
          body: "Dictated relay DM",
          metadata: {
            relay: VALID_RELAY,
            origin: "voice",
            voiceContext: VALID_VOICE_CONTEXT,
          },
        },
      }),
      deps,
    );
    expect(combined.status).toBe(201);
    const combinedId = (combined.body as { messageId: string }).messageId;

    const getVoice = await handle(
      request({ method: "GET", path: `/api/v1/messages/${voiceId}` }),
      deps,
    );
    expect(getVoice.status).toBe(200);
    expect(getVoice.body).toMatchObject({
      id: voiceId,
      metadata: { origin: "voice", voiceContext: VALID_VOICE_CONTEXT },
    });
    expect((getVoice.body as Record<string, unknown>).relay).toBeUndefined();

    const getCombined = await handle(
      request({ method: "GET", path: `/api/v1/messages/${combinedId}` }),
      deps,
    );
    expect(getCombined.status).toBe(200);
    expect(getCombined.body).toMatchObject({
      id: combinedId,
      relay: VALID_RELAY,
      metadata: {
        relay: VALID_RELAY,
        origin: "voice",
        voiceContext: VALID_VOICE_CONTEXT,
      },
    });
  });

  it("rejects malformed relay/voice metadata and spoofed daemon-owned keys with 400", async () => {
    const { deps, submitted, request } = await makeHarness();
    const invalidMetadatas: unknown[] = [
      {},
      { relay: { source: "ci", thread: "T-1/TH-1", author: "Operator" } },
      { relay: { source: "action-board", thread: "TH-1", author: "Operator" } },
      { relay: { source: "action-board", thread: "T-1/TH-1", author: "   " } },
      { relay: { source: "action-board", thread: "T-1/TH-1", author: "Operator", kind: "human" } },
      { origin: "voice" },
      { voiceContext: VALID_VOICE_CONTEXT },
      { peerTargets: { originThreadId: "th_spoof", peers: {} } },
      { relay: VALID_RELAY, peerTargets: { originThreadId: "th_spoof", peers: {} } },
    ];

    for (const metadata of invalidMetadatas) {
      const res = await handle(
        request({
          method: "POST",
          path: "/api/v1/messages",
          body: {
            to: { verb: "dm", name: "kernel" },
            body: "hello",
            metadata,
          },
        }),
        deps,
      );
      expect(res.status).toBe(400);
    }
    expect(submitted).toHaveLength(0);
  });

  it("omits metadata on ordinary messages and never leaks internal metadata keys", async () => {
    const { db, deps, request } = await makeHarness();
    await insertCanonicalMessage(db, {
      messageId: "m_internal_only",
      kind: "dm",
      fromName: OPERATOR_CALLER.name,
      fromAgentId: OPERATOR_CALLER.agentId,
      toName: "kernel",
      toAgentId: "a_kernel",
      body: "plain DM",
      provenance: { from: OPERATOR_CALLER.name, kind: Kind.Human, locality: "local" },
      createdAt: 1_700_000_000_999,
      metadata: { peerTargets: { originThreadId: "", peers: {} }, busEnvelope: { v: 1 } },
    });

    const dmHistoryRes = await handle(
      request({ method: "GET", path: "/api/v1/dms/kernel/history" }),
      deps,
    );
    expect(dmHistoryRes.status).toBe(200);
    const dmRows = dmHistoryRes.body as Array<Record<string, unknown>>;
    expect(dmRows[0]?.metadata).toBeUndefined();

    const getRes = await handle(
      request({ method: "GET", path: "/api/v1/messages/m_internal_only" }),
      deps,
    );
    expect(getRes.status).toBe(200);
    expect((getRes.body as Record<string, unknown>).metadata).toBeUndefined();
  });
});
