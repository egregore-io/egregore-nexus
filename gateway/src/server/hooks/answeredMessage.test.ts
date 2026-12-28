// @vitest-environment node
import { createClient } from "@libsql/client";
import type { HookAfterReceiptRequest, SendRequest } from "@shared/types";
import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it, vi } from "vitest";

import { removeTempPath } from "../../test/removeTempPath";
import type { ApiRequest } from "../api/http";
import { handle } from "../api/router";
import type { CanonicalProjectionEvent } from "../projection/apply";
import { migrateGatewayStore } from "../store/migrations";
import { AfterReceiptProcessor } from "./afterReceipt";
import { createAfterReceiptAdapter } from "./eventAdapter";
import { applyDurableHooksTestSchema } from "./test-fixtures/durableHooksSchema";

describe("the message a reply answers", () => {
  it("goes to Nexus together with the reply and what shows where it comes from", async () => {
    const sent: SendRequest[] = [];
    const send = vi.fn(async (request: SendRequest) => {
      sent.push(request);
      return { messageId: "m_reply" };
    });
    const request = {
      method: "POST",
      path: "/api/v1/messages",
      query: {},
      headers: {},
      caller: {
        name: "alpha",
        project: "default",
        agentId: "a_alpha",
        sessionId: "s_alpha",
        kind: "agent",
        tier: "agent",
      },
      body: { to: { verb: "reply" }, body: "yes", originProof: "from-nexus" },
    } as unknown as ApiRequest;
    const deps = {
      messagePost: { send },
      resolveReplyTarget: async () => ({
        kind: "dm",
        toName: "operator",
        toAgentId: "h_operator",
        messageId: "m_question",
      }),
    } as unknown as Parameters<typeof handle>[1];

    expect((await handle(request, deps)).status).toBe(201);

    expect(sent).toHaveLength(1);
    expect(sent[0]).toMatchObject({
      to: { verb: "dm", agentId: "h_operator" },
      answers: ["m_question"],
      originProof: "from-nexus",
    });
  });

  it.each([101, 1024, 1500])("goes to Nexus also when it answers %i messages at once", async (count) => {
    const sent: SendRequest[] = [];
    const answers = Array.from({ length: count }, (_, number) => `m_${number}`);
    const request = {
      method: "POST",
      path: "/api/v1/messages",
      query: {},
      headers: {},
      caller: { name: "alpha", project: "default", agentId: "a_alpha", sessionId: "s_alpha", kind: "agent", tier: "agent" },
      body: { to: { verb: "dm", name: "operator" }, body: "yes", autoReply: true, answers },
    } as unknown as ApiRequest;
    const deps = {
      messagePost: {
        send: async (message: SendRequest) => {
          sent.push(message);
          return { messageId: "m_reply" };
        },
      },
    } as unknown as Parameters<typeof handle>[1];

    expect((await handle(request, deps)).status).toBe(201);

    expect(sent).toHaveLength(1);
    expect((sent[0] as { answers?: string[] }).answers).toEqual(answers.slice(-1024));
  });

  it("is told to the hooks after a message", async () => {
    const path = join(tmpdir(), `nexus-answered-message-${randomUUID()}.db`);
    const db = createClient({ url: `file:${path}` });
    try {
      await migrateGatewayStore(db);
      await applyDurableHooksTestSchema(db);
      const accepted: CanonicalProjectionEvent = {
        eventId: "message:m_reply",
        daemonEpoch: "boot-1",
        seq: 1,
        occurredAt: 10,
        kind: "message.accepted",
        version: 1,
        payload: {
          messageId: "m_reply",
          scope: "dm",
          fromName: "alpha",
          fromAgentId: "a_alpha",
          toName: "operator",
          toAgentId: "h_operator",
          body: "yes",
          answers: ["m_question"],
          metadata: {},
          createdAt: 10,
        },
      };
      const requests: HookAfterReceiptRequest[] = [];
      const processor = new AfterReceiptProcessor(db, {
        execute: async (request) => {
          requests.push(request);
          return { invocationId: request.invocationId, executedBy: [] };
        },
        mergeDaemon: async () => undefined,
      });
      await processor.accept(accepted);

      const adapter = createAfterReceiptAdapter();
      const told = adapter.payload(adapter.initial(requests[0]!));
      expect(told.message).toMatchObject({ body: "yes", answers: ["m_question"] });
    } finally {
      db.close();
      await removeTempPath(path);
    }
  });
});
