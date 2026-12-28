import { describe, expect, it, vi } from "vitest";

import { sendViaCommandIngress } from "./commandIngress";
import type { GatewayCallerIdentity } from "@server/api/http";
import { DaemonIpcError } from "@server/daemon/ipc";
import { Kind, Locality, Tier, type SendRequest } from "@shared/types";

const caller: GatewayCallerIdentity = {
  name: "Alex",
  project: "default",
  sessionId: "s_human",
  clientKey: "ck_human",
};

const req: SendRequest = {
  to: { verb: "post", thread: "design" },
  body: "hello through command ingress",
  summary: "hello",
  mention: ["bianca"],
};

describe("sendViaCommandIngress", () => {
  it("submits a message.post.send command over daemon IPC and returns the daemon-written Ack", async () => {
    const calls: Array<{ kind: string; request: unknown; caller: unknown; options: unknown }> = [];

    const ack = await sendViaCommandIngress(req, caller, {
      genCommandId: () => "cmd_test_1",
      now: () => 1_000,
      daemonCommand: async (kind, request, ipcCaller, options) => {
        calls.push({ kind, request, caller: ipcCaller, options });
        return { messageId: "m_done", fanout: 2 };
      },
    });

    expect(ack).toEqual({ messageId: "m_done" });

    expect(calls).toHaveLength(1);
    expect(calls[0]).toMatchObject({
      kind: "message.post.send",
      request: req,
      caller: {
        project: "default",
        name: "Alex",
        sessionId: "s_human",
        runtimeId: "s_human",
        clientKey: "ck_human",
        kind: "human",
        locality: "local",
        tier: "admin",
      },
      options: {
        commandId: "cmd_test_1",
      },
    });
    expect(calls[0]?.caller).not.toHaveProperty("agentId");
  });

  it("forwards caller-provided idempotency keys on message post intents", async () => {
    const seen: Array<{ commandId?: string; idempotencyKey?: string }> = [];

    const ack = await sendViaCommandIngress(
      req,
      caller,
      {
        genCommandId: () => "cmd_idempotent",
        now: () => 1_000,
        daemonCommand: async (_kind, _request, _caller, options) => {
          seen.push({ commandId: options.commandId, idempotencyKey: options.idempotencyKey });
          return { messageId: "m_done", fanout: 1 };
        },
      },
      { idempotencyKey: "web:post:design:client-1" },
    );

    expect(ack).toEqual({ messageId: "m_done" });
    expect(seen).toEqual([{
      commandId: "cmd_idempotent",
      idempotencyKey: "web:post:design:client-1",
    }]);
  });

  it("rejects whitespace-only message bodies before submitting command intents", async () => {
    const daemonCommand = vi.fn();

    await expect(
      sendViaCommandIngress({ ...req, body: " \n\t " }, caller, {
        daemonCommand,
        genCommandId: () => "cmd_empty",
      }),
    ).rejects.toMatchObject({
      code: 400,
      message: expect.stringContaining("body"),
    });

    expect(daemonCommand).not.toHaveBeenCalled();
  });

  it("maps daemon IPC errors to GatewayError", async () => {
    await expect(
      sendViaCommandIngress(req, caller, {
        genCommandId: () => "cmd_error",
        now: () => 1_000,
        daemonCommand: async () => {
          throw new DaemonIpcError("invalid target", -32602);
        },
      }),
    ).rejects.toMatchObject({
      code: 400,
      message: "invalid target",
    });
  });

  it("maps unavailable daemon IPC to 503 GatewayError", async () => {
    await expect(
      sendViaCommandIngress(req, caller, {
        genCommandId: () => "cmd_unavailable",
        daemonCommand: async () => {
          throw new DaemonIpcError("Nexus daemon IPC endpoint is unavailable");
        },
      }),
    ).rejects.toMatchObject({
      code: 503,
      message: expect.stringContaining("unavailable"),
    });
  });

  it("requires durable human identity fields", async () => {
    await expect(
      sendViaCommandIngress(req, { name: "Alex", project: "default" }, { daemonCommand: vi.fn() }),
    ).rejects.toMatchObject({
      code: 401,
      message: expect.stringContaining("logged-in human"),
    });
  });

  it("rejects a web caller with session id but no client key", async () => {
    await expect(
      sendViaCommandIngress(
        req,
        { name: "Alex", project: "default", sessionId: "s_human" },
        { daemonCommand: vi.fn() },
      ),
    ).rejects.toMatchObject({
      code: 401,
      message: expect.stringContaining("logged-in human"),
    });
  });

  it("accepts a gateway-bound external human principal without a native client key", async () => {
    const calls: Array<{ caller: unknown }> = [];
    const external: GatewayCallerIdentity = {
      name: "outside-user",
      project: "default",
      sessionId: "transport:telegram",
      kind: Kind.Human,
      locality: Locality.External,
      access: "guest",
      principalId: "x_outside",
      tier: Tier.Agent,
      credentialFacet: "source",
    };

    await expect(sendViaCommandIngress(req, external, {
      genCommandId: () => "cmd_external_transport",
      now: () => 1_000,
      daemonCommand: async (_kind, _request, ipcCaller) => {
        calls.push({ caller: ipcCaller });
        return { messageId: "m_external", fanout: 1 };
      },
    })).resolves.toEqual({ messageId: "m_external" });

    expect(calls[0]?.caller).toMatchObject({
      sessionId: "transport:telegram",
      principalId: "x_outside",
      kind: "human",
      locality: "external",
    });
    expect(calls[0]?.caller).not.toHaveProperty("clientKey");
  });

  it.each([
    ["external agent", { kind: Kind.Agent }],
    ["local kind", { locality: Locality.Local }],
    ["trusted kind", { locality: Locality.Trusted }],
    ["local principal", { principalId: "h_local" }],
    ["non-transport session", { sessionId: "source:telegram" }],
    ["non-source facet", { credentialFacet: "human" as const }],
    ["agent-shaped caller", { agentId: "a_intruder" }],
    ["wrong access", { access: "admin" }],
    ["wrong tier", { tier: Tier.Admin }],
    ["mismatched runtime", { runtimeId: "transport:other" }],
  ])("rejects a client-key-less %s before command mutation", async (_label, changed) => {
    const daemonCommand = vi.fn();
    const external: GatewayCallerIdentity = {
      name: "outside-user",
      project: "default",
      sessionId: "transport:telegram",
      kind: Kind.Human,
      locality: Locality.External,
      access: "guest",
      principalId: "x_outside",
      tier: Tier.Agent,
      credentialFacet: "source",
      ...changed,
    };

    await expect(sendViaCommandIngress(req, external, { daemonCommand })).rejects.toMatchObject({ code: 401 });
    expect(daemonCommand).not.toHaveBeenCalled();
  });
});
