// @vitest-environment node
import { createClient, type Client } from "@libsql/client";
import { describe, expect, it, vi } from "vitest";
import { AcpChannelError, type DaemonAcpChannel } from "./daemonChannel";
import {
  dispatchOverTheWirePromptViaAcp,
  isOverTheWirePromptCaller,
} from "./overTheWirePrompt";
import { handleConversationPromptPost } from "../httpApi/conversation.prompt";
import { applyGatewayDurableTestSchema } from "../store/tests/durableTestSchema";
import { Kind, Locality, Tier } from "@shared/types";

function makeFakeAcpChannel(frames: Array<Record<string, unknown>>): {
  channel: DaemonAcpChannel;
  sent: Array<Record<string, unknown>>;
  closed: { value: boolean };
} {
  const sent: Array<Record<string, unknown>> = [];
  const queue = frames.map((f) => JSON.stringify(f));
  const closed = { value: false };
  const channel: DaemonAcpChannel = {
    profile: {
      target: {
        agentId: "a_triage",
        runtimeId: "s_triage",
        sessionId: "s_triage",
        conversationId: "primary",
      },
      sendMethods: ["initialize", "session/prompt"],
      limitations: [],
      backend: "structured-bridge",
    },
    async send(raw: string) {
      sent.push(JSON.parse(raw) as Record<string, unknown>);
    },
    async receive() {
      return queue.shift() ?? null;
    },
    async close() {
      closed.value = true;
    },
  };
  return { channel, sent, closed };
}

async function createPeerDb(): Promise<Client> {
  const db = createClient({ url: ":memory:" });
  await applyGatewayDurableTestSchema(db);
  await db.execute(
    `INSERT INTO gateway_peer_links
     (node_name, link_id, direction, mode, approval_state, generation, token_hash, status, created_at, updated_at)
     VALUES ('phone-node', 'pl_1', 'inbound', 'owner', 'approved', 1, 'hash', 'connected', 1, 1)`,
  );
  await db.execute(
    `INSERT INTO core_shared_runtime_status_v1 (runtime_id, agent_id, session_id, harness, mode, status, updated_at)
     VALUES ('s_triage', 'a_triage', 's_triage', 'claude', 'headed', 'online', 1)`,
  );
  return db;
}

describe("over-the-wire Gateway prompts via acp_channel::open", () => {
  it("classifies remote/phone/peer callers as over-the-wire and keeps local-operator and local passkey local", () => {
    expect(isOverTheWirePromptCaller(null, true)).toBe(true);
    expect(
      isOverTheWirePromptCaller(
        {
          id: "owner-remote",
          name: "owner",
          project: "default",
          kind: Kind.Human,
          tier: Tier.Admin,
          locality: Locality.External,
          access: "owner",
        },
        false,
      ),
    ).toBe(true);
    expect(
      isOverTheWirePromptCaller(
        {
          id: "owner-local-passkey",
          name: "owner",
          project: "default",
          kind: Kind.Human,
          tier: Tier.Admin,
          locality: Locality.Local,
          access: "owner",
        },
        false,
      ),
    ).toBe(false);
    expect(
      isOverTheWirePromptCaller(
        {
          id: "local-op",
          name: "owner",
          project: "default",
          kind: Kind.Human,
          tier: Tier.Admin,
          locality: Locality.Local,
          access: "operator",
        },
        false,
      ),
    ).toBe(false);
  });

  it("omits conversationId on open, forwards clientMessageId in session/prompt, and settles on api_accepted", async () => {
    const fake = makeFakeAcpChannel([
      { jsonrpc: "2.0", id: "gw-acp-init", result: { protocolVersion: 1 } },
      {
        jsonrpc: "2.0",
        method: "_nexus/session/reception",
        params: { sessionId: "primary", requestId: "gw-acp-prompt", stage: "api_accepted" },
      },
    ]);
    let openedTarget: Record<string, unknown> | undefined;
    const res = await dispatchOverTheWirePromptViaAcp({
      target: { agentId: "a_triage", runtimeId: "s_triage", sessionId: "s_triage" },
      caller: {
        id: "phone",
        name: "owner",
        project: "default",
        kind: Kind.Human,
        tier: Tier.Admin,
        locality: Locality.External,
        access: "owner",
      },
      text: "hello from phone",
      clientMessageId: "cm_phone_1",
      openChannel: async (t) => {
        openedTarget = t as unknown as Record<string, unknown>;
        return fake.channel;
      },
    });
    expect(openedTarget).not.toHaveProperty("conversationId");
    expect(res).toEqual({
      commandId: "cm_phone_1",
      sessionId: "s_triage",
      runtimeId: "s_triage",
      state: "completed",
      admission: "submitted",
    });
    expect(fake.sent.map((m) => m.method)).toEqual(["initialize", "session/prompt"]);
    expect((fake.sent[1]!.params as Record<string, unknown>)._meta).toEqual({
      nexus: { clientMessageId: "cm_phone_1" },
    });
    expect(fake.closed.value).toBe(true);
  });

  it("returns queued admission on terminal_received(native_queued) without waiting for full turn", async () => {
    const fake = makeFakeAcpChannel([
      { jsonrpc: "2.0", id: "gw-acp-init", result: { protocolVersion: 1 } },
      {
        jsonrpc: "2.0",
        method: "_nexus/session/reception",
        params: {
          sessionId: "primary",
          requestId: "gw-acp-prompt",
          stage: "terminal_received",
          admission: "native_queued",
        },
      },
    ]);
    const res = await dispatchOverTheWirePromptViaAcp({
      target: { agentId: "a_triage", runtimeId: "s_triage", sessionId: "s_triage" },
      caller: {
        id: "phone",
        name: "owner",
        project: "default",
        kind: Kind.Human,
        tier: Tier.Admin,
        locality: Locality.External,
        access: "owner",
      },
      text: "queued from phone",
      openChannel: async () => fake.channel,
    });
    expect(res.state).toBe("queued");
    expect(res.admission).toBe("native_queued");
    expect(fake.closed.value).toBe(true);
  });

  it("maps typed ACP open refusals accurately: -32601 -> 501, unavailable -> 503, -32003 -> 403, receive hang -> 504", async () => {
    const caller = {
      id: "phone",
      name: "owner",
      project: "default",
      kind: Kind.Human,
      tier: Tier.Admin,
      locality: Locality.External,
      access: "owner",
    };
    const target = { agentId: "a_raw", runtimeId: "s_raw", sessionId: "s_raw" };

    await expect(
      dispatchOverTheWirePromptViaAcp({
        target,
        caller,
        text: "no fallback",
        openChannel: async () => {
          throw new AcpChannelError("invalid_ack", -32601);
        },
      }),
    ).rejects.toMatchObject({ status: 501, code: "acp_unsupported" });

    await expect(
      dispatchOverTheWirePromptViaAcp({
        target,
        caller,
        text: "daemon down",
        openChannel: async () => {
          throw new AcpChannelError("unavailable");
        },
      }),
    ).rejects.toMatchObject({ status: 503, code: "acp_unavailable" });

    await expect(
      dispatchOverTheWirePromptViaAcp({
        target,
        caller,
        text: "forbidden",
        openChannel: async () => {
          throw new AcpChannelError("invalid_ack", -32003);
        },
      }),
    ).rejects.toMatchObject({ status: 403, code: "acp_forbidden" });

    // Bounded receive timeout (never hangs forever).
    const hangingChannel: DaemonAcpChannel = {
      profile: {
        target: { agentId: "a_raw", runtimeId: "s_raw", sessionId: "s_raw" },
        sendMethods: ["initialize", "session/prompt"],
        limitations: [],
        backend: "structured-bridge",
      },
      async send() {},
      async receive() {
        return await new Promise<string | null>(() => {});
      },
      async close() {},
    };
    await expect(
      dispatchOverTheWirePromptViaAcp({
        target,
        caller,
        text: "hang",
        timeoutMs: 30,
        openChannel: async () => hangingChannel,
      }),
    ).rejects.toMatchObject({ status: 504, code: "acp_timeout" });
  });

  it("POST /api/conversation/prompt for delegated peerAuth uses openAcpChannel and never falls back to commandIngress", async () => {
    const db = await createPeerDb();
    try {
      const fake = makeFakeAcpChannel([
        { jsonrpc: "2.0", id: "gw-acp-init", result: { protocolVersion: 1 } },
        {
          jsonrpc: "2.0",
          method: "_nexus/session/reception",
          params: { sessionId: "primary", requestId: "gw-acp-prompt", stage: "api_accepted" },
        },
      ]);
      const openAcpChannel = vi.fn(async () => fake.channel);
      const req = new Request("https://node.egregorelabs.io/api/conversation/prompt", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          agentId: "a_triage",
          expectedSessionId: "s_triage",
          expectedRuntimeId: "s_triage",
          text: "peer prompt over wire",
          clientMessageId: "cm_peer_1",
        }),
      });
      const res = await handleConversationPromptPost(req, {
        canonicalDb: () => db,
        openAcpChannel,
        peerAuth: {
          operation: "session.prompt",
          peerNode: "phone-node",
          linkGeneration: 1,
          linkMode: "owner",
          target: { agentId: "a_triage", sessionId: "s_triage", runtimeId: "s_triage" },
          caller: {
            id: "peer:phone-node",
            sessionId: "peer:phone-node",
            name: "owner@phone-node",
            project: "default",
            kind: Kind.Human,
            tier: Tier.Agent,
            locality: Locality.Trusted,
            access: "peer",
            principalId: "peer:phone-node",
          },
        },
      });
      expect(res.status).toBe(201);
      expect(openAcpChannel).toHaveBeenCalledOnce();
      const body = (await res.json()) as { ok: boolean; receipt: Record<string, unknown> };
      expect(body.ok).toBe(true);
      expect(body.receipt.transport).toBe("acp_channel");
      expect(body.receipt.clientMessageId).toBe("cm_peer_1");

      // And when the target owner does not support ACP, returns 501 with zero fallback.
      const refusedRes = await handleConversationPromptPost(
        new Request("https://node.egregorelabs.io/api/conversation/prompt", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({
            agentId: "a_triage",
            expectedSessionId: "s_triage",
            expectedRuntimeId: "s_triage",
            text: "peer prompt refused",
          }),
        }),
        {
          canonicalDb: () => db,
          openAcpChannel: async () => {
            throw new AcpChannelError("invalid_ack", -32601);
          },
          peerAuth: {
            operation: "session.prompt",
            peerNode: "phone-node",
            linkGeneration: 1,
            linkMode: "owner",
            target: { agentId: "a_triage", sessionId: "s_triage", runtimeId: "s_triage" },
            caller: {
              id: "peer:phone-node",
              sessionId: "peer:phone-node",
              name: "owner@phone-node",
              project: "default",
              kind: Kind.Human,
              tier: Tier.Agent,
              locality: Locality.Trusted,
              access: "peer",
              principalId: "peer:phone-node",
            },
          },
        },
      );
      expect(refusedRes.status).toBe(501);
      const errBody = (await refusedRes.json()) as { code: string };
      expect(errBody.code).toBe("acp_unsupported");
    } finally {
      db.close();
    }
  });

  it("accepts phone/relay sends to headed Codex and headed OpenCode via structured exemption (never 501)", async () => {
    const db = await createPeerDb();
    try {
      await db.execute(
        `INSERT INTO core_shared_runtime_status_v1 (runtime_id, agent_id, session_id, harness, mode, status, updated_at)
         VALUES ('rt_timber', 'a_timber', NULL, 'codex', 'headed', 'online', 1),
                ('s_opencode', 'a_opencode', 's_opencode', 'opencode', 'headed', 'online', 1)`,
      );

      await db.execute(
        `INSERT INTO identities_directory_v1 (agent_id, active_session_id) VALUES ('a_timber', 's_timber')`,
      );
      for (const target of [
        { agentId: "a_timber", sessionId: "s_timber", runtimeId: "rt_timber", label: "headed Codex" },
        { agentId: "a_opencode", sessionId: "s_opencode", runtimeId: "s_opencode", label: "headed OpenCode" },
      ]) {
        const openAcpChannel = vi.fn(async () => {
          throw new AcpChannelError("unavailable");
        });
        const daemonEnqueue = vi.fn(async () => ({
          commandId: `cmd_${target.sessionId}`,
          sessionId: target.sessionId,
          status: "pending" as const,
          revision: 1,
          seq: 1,
        }));
        const res = await handleConversationPromptPost(
          new Request("https://node.egregorelabs.io/api/conversation/prompt", {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({
              agentId: target.agentId,
              expectedSessionId: target.sessionId,
              expectedRuntimeId: target.runtimeId,
              text: `phone send to ${target.label}`,
              clientMessageId: `cm_${target.sessionId}`,
            }),
          }),
          {
            canonicalDb: () => db,
            openAcpChannel,
            commandIngress: { daemonEnqueue },
            peerAuth: {
              operation: "session.prompt",
              peerNode: "phone-node",
              linkGeneration: 1,
              linkMode: "owner",
              target: {
                agentId: target.agentId,
                sessionId: target.sessionId,
                runtimeId: target.runtimeId,
              },
              caller: {
                id: "peer:phone-node",
                sessionId: "peer:phone-node",
                name: "owner@phone-node",
                project: "default",
                kind: Kind.Human,
                tier: Tier.Agent,
                locality: Locality.Trusted,
                access: "peer",
                principalId: "peer:phone-node",
              },
            },
          },
        );
        expect(res.status, `${target.label} must be accepted, not 501`).toBe(201);
        expect(openAcpChannel).not.toHaveBeenCalled();
        expect(daemonEnqueue).toHaveBeenCalledOnce();
        const body = (await res.json()) as { ok: boolean; receipt: Record<string, unknown> };
        expect(body.ok).toBe(true);
        expect(body.receipt.clientMessageId).toBe(`cm_${target.sessionId}`);
      }
    } finally {
      db.close();
    }
  });
});
