import { describe, expect, it, vi } from "vitest";

import { localOperatorCaller } from "@server/auth/webAuthMode";
import { handleConversationInterruptPost } from "./conversation.interrupt";

describe("POST /api/conversation/interrupt", () => {
  it("forwards the authenticated caller over daemon IPC and returns the adapter interrupt result", async () => {
    const calls: Array<{ kind: string; request: unknown; caller: unknown; options: unknown }> = [];
    const response = await handleConversationInterruptPost(
      new Request("http://localhost/api/conversation/interrupt", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-nexus-operator-token": "nx_op_conv_interrupt",
        },
        body: JSON.stringify({
          name: "stale-name",
          agentId: "a_target",
          clientMessageId: "cm_interrupt",
        }),
      }),
      {
        env: { NEXUS_WEB_AUTH_MODE: "local" },
        verifyLocalOperatorToken: async (tok) => tok === "nx_op_conv_interrupt",
        commandIngress: {
          genCommandId: () => "cmd_interrupt",
          timeoutMs: 50,
          daemonCommand: async (kind, request, caller, options) => {
            calls.push({ kind, request, caller, options });
            return { interrupted: true };
          },
        },
      },
    );

    expect(response.status).toBe(201);
    await expect(response.json()).resolves.toEqual({
      ok: true,
      result: { interrupted: true },
    });
    const local = localOperatorCaller();
    expect(calls).toHaveLength(1);
    expect(calls[0]).toMatchObject({
      kind: "harness.interrupt",
      request: {
        name: "stale-name",
        agentId: "a_target",
        clientMessageId: "cm_interrupt",
      },
      caller: {
        name: local.name,
        sessionId: "local-operator",
        kind: "human",
        locality: "local",
      },
      options: {
        commandId: "cmd_interrupt",
        idempotencyKey: "cm_interrupt",
      },
    });
  });

  it("rejects unauthenticated remote requests before daemon command ingress", async () => {
    const daemonCommand = vi.fn();
    const response = await handleConversationInterruptPost(
      new Request("http://localhost/api/conversation/interrupt", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ name: "target", clientMessageId: "cm_no_auth" }),
      }),
      { env: { NEXUS_WEB_AUTH_MODE: "remote" }, commandIngress: { daemonCommand } },
    );

    expect(response.status).toBe(401);
    expect(daemonCommand).not.toHaveBeenCalled();
  });
});
