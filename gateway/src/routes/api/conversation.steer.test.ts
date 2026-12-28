import { describe, expect, it, vi } from "vitest";

import { localOperatorCaller } from "@server/auth/webAuthMode";
import { DaemonIpcError } from "@server/daemon/ipc";
import { GatewayError } from "@server/api/http";
import { handleConversationSteerPost } from "./conversation.steer";
import { asLocalOperatorHandler } from "../../test/localOperator";

describe("POST /api/conversation/steer", () => {
  it.each([{ delivery: "auto" }, { modelSelection: { modelId: "other" } }])(
    "rejects unsupported intent before enqueue %j",
    async (options) => {
      const daemonCommand = vi.fn();
      const response = await asLocalOperatorHandler(handleConversationSteerPost)(
        new Request("http://localhost/api/conversation/steer", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({
            agentId: "a_target",
            expectedSessionId: "s_target",
            text: "do not downgrade",
            ...options,
          }),
        }),
        {
          env: { NEXUS_WEB_AUTH_MODE: "local" },
          commandIngress: { daemonCommand, timeoutMs: 0 },
        },
      );
      expect(response.status).toBe(400);
      expect(daemonCommand).not.toHaveBeenCalled();
    },
  );
  it("gives native steer acceptance longer than the generic daemon IPC deadline", async () => {
    const calls: Array<{ kind: string; timeoutMs: number | undefined }> = [];
    const res = await asLocalOperatorHandler(handleConversationSteerPost)(
      new Request("http://localhost/api/conversation/steer", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          name: "ellie",
          text: "redirect the active turn",
          clientMessageId: "cm_steer_slow_acceptance",
        }),
      }),
      {
        env: { NEXUS_WEB_AUTH_MODE: "local" },
        commandIngress: {
          nexusHome: "/tmp/nexus-steer-timeout-contract",
          daemonBootId: async () => "boot_steer_timeout_contract",
          daemonCommand: async (kind, _request, _caller, options) => {
            calls.push({ kind, timeoutMs: options.timeoutMs });
            if (kind === "identity.register") return { sessionId: "s_local_operator" };
            return { accepted: true, delivery: "steered", turnId: "turn_slow" };
          },
        },
      },
    );

    expect(res.status).toBe(201);
    expect(calls.find((call) => call.kind === "harness.steer")?.timeoutMs).toBe(30_000);
  });

  it("waits for done and returns the native steer result with an idempotent command", async () => {
    const calls: Array<{ kind: string; request: unknown; caller: unknown; options: unknown }> = [];

    const res = await asLocalOperatorHandler(handleConversationSteerPost)(
      new Request("http://localhost/api/conversation/steer", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          agentId: "a_ellie",
          text: "check the active migration first",
          clientMessageId: "cm_steer_1",
        }),
      }),
      {
        env: { NEXUS_WEB_AUTH_MODE: "local" },
        commandIngress: {
          genCommandId: () => "cmd_steer_done",
          timeoutMs: 50,
          daemonCommand: async (kind, request, caller, options) => {
            calls.push({ kind, request, caller, options });
            return { accepted: true, delivery: "steered", turnId: "turn_7" };
          },
        },
      },
    );

    expect(res.status).toBe(201);
    await expect(res.json()).resolves.toEqual({
      ok: true,
      result: { accepted: true, delivery: "steered", turnId: "turn_7" },
    });

    const local = localOperatorCaller();
    expect(calls).toHaveLength(1);
    expect(calls[0]).toMatchObject({
      kind: "harness.steer",
      caller: {
        name: local.name,
        sessionId: "local-operator",
      },
      options: {
        commandId: "cmd_steer_done",
        idempotencyKey: "cm_steer_1",
      },
      request: {
        name: "a_ellie",
        agentId: "a_ellie",
        text: "check the active migration first",
        clientMessageId: "cm_steer_1",
      },
    });
  });

  it("does not report a timed-out steer as accepted", async () => {
    const res = await asLocalOperatorHandler(handleConversationSteerPost)(
      new Request("http://localhost/api/conversation/steer", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ name: "ellie", text: "steer this turn" }),
      }),
      {
        env: { NEXUS_WEB_AUTH_MODE: "local" },
        commandIngress: {
          genCommandId: () => "cmd_steer_claimed",
          timeoutMs: 50,
          daemonCommand: async () => {
            throw new GatewayError(504, "command intent timed out after 50ms");
          },
        },
      },
    );

    expect(res.status).toBe(504);
    await expect(res.json()).resolves.toEqual({
      error: "command intent timed out after 50ms",
    });
  });

  it("maps an inactive-turn daemon rejection to an HTTP conflict", async () => {
    const res = await asLocalOperatorHandler(handleConversationSteerPost)(
      new Request("http://localhost/api/conversation/steer", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          name: "ellie",
          text: "steer only if the turn is still active",
          clientMessageId: "cm_stale_steer",
        }),
      }),
      {
        env: { NEXUS_WEB_AUTH_MODE: "local" },
        commandIngress: {
          genCommandId: () => "cmd_stale_steer",
          timeoutMs: 50,
          daemonCommand: async () => {
            throw new DaemonIpcError("no active turn to steer", -32006);
          },
        },
      },
    );

    expect(res.status).toBe(409);
    await expect(res.json()).resolves.toEqual({
      error: "no active turn to steer",
    });
  });

  it("rejects unauthenticated remote requests before command ingress", async () => {
    const daemonCommand = vi.fn();
    const res = await handleConversationSteerPost(
      new Request("http://localhost/api/conversation/steer", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ name: "ellie", text: "steer this turn" }),
      }),
      {
        env: { NEXUS_WEB_AUTH_MODE: "remote" },
        commandIngress: { daemonCommand },
      },
    );

    expect(res.status).toBe(401);
    await expect(res.json()).resolves.toEqual({ error: "not logged in" });
    expect(daemonCommand).not.toHaveBeenCalled();
  });
});
