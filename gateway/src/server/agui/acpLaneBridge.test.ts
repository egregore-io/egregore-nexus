import { describe, expect, it, vi } from "vitest";
import {
  ACP_PRIMARY_SESSION_ID,
  ACP_QUEUE_MUTATE_METHOD,
  ACP_QUEUE_SNAPSHOT_METHOD,
  ACP_SEND_QUEUED_NOW_METHOD,
  acpErrorCodeToHttpStatus,
  aguiAcpBridgeEnabled,
  aguiInputToAcpPrompt,
  aguiInterruptToAcpCancel,
  aguiQueueMutationToAcp,
  aguiQueueSnapshotToAcp,
  aguiSendNowToAcp,
  createAguiAcpLaneBridge,
} from "./acpLaneBridge";
import { AcpAuthorityError, type AcpChannelAuthority, type AcpAuthorityOperation } from "../acp/authority";
import { AcpChannelError, type AcpChannelProfile, type DaemonAcpChannel } from "../acp/daemonChannel";
import { Kind, Tier } from "@shared/types";

const BASE_BINDING = { agentId: "ag_1", runtimeId: "rt_1", sessionId: "s_1" };
const BASE_CALLER = {
  credentialFacet: "human" as const,
  principalId: "p_1",
  tokenId: undefined,
  clientKey: "ck_1",
  agentId: undefined,
  sessionId: "human_1",
  runtimeId: undefined,
  kind: Kind.Human,
  locality: "local" as const,
  access: "write" as const,
  tier: Tier.Admin,
  project: "default",
  name: "owner",
  scopes: ["agent:read", "message:send", "agent:configure"],
};

function makeAuthority(overrides: Partial<AcpChannelAuthority> = {}): AcpChannelAuthority {
  return {
    caller: { ...BASE_CALLER } as unknown as AcpChannelAuthority["caller"],
    binding: { ...BASE_BINDING },
    ...overrides,
  };
}

function makeRequest(url = "http://gateway.local/api/agui/ws?agentId=ag_1&session=s_1") {
  return new Request(url, { headers: { origin: "http://gateway.local" } });
}

function makeFakeChannel(opts: {
  sendMethods?: string[];
  target?: AcpChannelProfile["target"];
  replies?: Array<string | null | (() => Promise<string | null>)>;
  onSend?: (raw: string) => void;
} = {}) {
  const sent: string[] = [];
  const queue = [...(opts.replies ?? [])];
  let closeCount = 0;
  let closeResolve: (() => void) | undefined;
  const closed = new Promise<void>((resolve) => {
    closeResolve = resolve;
  });

  const channel: DaemonAcpChannel = {
    profile: {
      target: opts.target ?? { ...BASE_BINDING },
      sendMethods: opts.sendMethods ?? ["initialize", "session/prompt", "session/cancel", ACP_SEND_QUEUED_NOW_METHOD],
      limitations: [],
      backend: "structured-bridge",
    },
    async send(raw: string) {
      sent.push(raw);
      opts.onSend?.(raw);
    },
    async receive() {
      const next = queue.shift();
      if (next === undefined) return null;
      return typeof next === "function" ? next() : next;
    },
    async close() {
      closeCount += 1;
      closeResolve?.();
    },
  };
  return { channel, sent, getCloseCount: () => closeCount, closed };
}

describe("agui acpLaneBridge codecs and flag", () => {
  it("keeps the bridge strictly opt-in by default", () => {
    expect(aguiAcpBridgeEnabled({})).toBe(false);
    expect(aguiAcpBridgeEnabled({ NEXUS_AGUI_ACP_BRIDGE: "" })).toBe(false);
    expect(aguiAcpBridgeEnabled({ NEXUS_AGUI_ACP_BRIDGE: "0" })).toBe(false);
    expect(aguiAcpBridgeEnabled({ NEXUS_AGUI_ACP_BRIDGE: "false" })).toBe(false);
    expect(aguiAcpBridgeEnabled({ NEXUS_AGUI_ACP_BRIDGE: "1" })).toBe(true);
    expect(aguiAcpBridgeEnabled({ NEXUS_AGUI_ACP_BRIDGE: "TRUE" })).toBe(true);
  });

  it("encodes pure AG-UI -> ACP frames without leaking foreign selectors", () => {
    expect(aguiInputToAcpPrompt(7, "hello")).toEqual({
      jsonrpc: "2.0",
      id: 7,
      method: "session/prompt",
      params: { sessionId: ACP_PRIMARY_SESSION_ID, prompt: [{ type: "text", text: "hello" }] },
    });
    expect(aguiInterruptToAcpCancel()).toEqual({
      jsonrpc: "2.0",
      method: "session/cancel",
      params: { sessionId: ACP_PRIMARY_SESSION_ID },
    });
    expect(aguiQueueSnapshotToAcp("snap-1")).toEqual({
      jsonrpc: "2.0",
      id: "snap-1",
      method: ACP_QUEUE_SNAPSHOT_METHOD,
      params: { sessionId: ACP_PRIMARY_SESSION_ID },
    });
    expect(aguiSendNowToAcp("now-1")).toEqual({
      jsonrpc: "2.0",
      id: "now-1",
      method: ACP_SEND_QUEUED_NOW_METHOD,
      params: { sessionId: ACP_PRIMARY_SESSION_ID },
    });
    const mut = aguiQueueMutationToAcp("m-1", {
      action: "edit",
      clientMutationId: "cm-1",
      commandId: "cmd_1",
      expectedRevision: 3,
      text: "updated",
      ...({ agentId: "evil", expectedSessionId: "s_evil", name: "evil" } as object),
    });
    expect(mut).toEqual({
      jsonrpc: "2.0",
      id: "m-1",
      method: ACP_QUEUE_MUTATE_METHOD,
      params: {
        sessionId: ACP_PRIMARY_SESSION_ID,
        action: "edit",
        clientMutationId: "cm-1",
        commandId: "cmd_1",
        expectedRevision: 3,
        text: "updated",
      },
    });
  });

  it("maps ACP JSON-RPC error codes to HTTP-equivalent statuses", () => {
    expect(acpErrorCodeToHttpStatus(-32602, ACP_QUEUE_MUTATE_METHOD)).toBe(400);
    expect(acpErrorCodeToHttpStatus(-32601, ACP_QUEUE_MUTATE_METHOD)).toBe(400);
    expect(acpErrorCodeToHttpStatus(-32001, ACP_QUEUE_MUTATE_METHOD)).toBe(403);
    expect(acpErrorCodeToHttpStatus(-32003, ACP_QUEUE_MUTATE_METHOD)).toBe(404);
    expect(acpErrorCodeToHttpStatus(-32000, ACP_QUEUE_MUTATE_METHOD)).toBe(409);
    expect(acpErrorCodeToHttpStatus(-32000, ACP_SEND_QUEUED_NOW_METHOD)).toBe(502);
    expect(acpErrorCodeToHttpStatus(-32603, ACP_QUEUE_MUTATE_METHOD)).toBe(502);
  });
});

describe("createAguiAcpLaneBridge", () => {
  it("translates queue mutation over ACP, skips notifications and server callbacks, and always closes backend", async () => {
    const ops: AcpAuthorityOperation[] = [];
    const authorize = vi.fn(async (_req, _sel, op: AcpAuthorityOperation) => {
      ops.push(op);
      return makeAuthority();
    });
    const fake = makeFakeChannel({
      replies: [
        // Asynchronous notification arriving first
        JSON.stringify({ jsonrpc: "2.0", method: "session/update", params: { sessionId: "primary", update: {} } }),
        // Server->client permission callback arriving ahead of response — must NOT be answered
        JSON.stringify({ jsonrpc: "2.0", id: "cb-1", method: "session/request_permission", params: { sessionId: "primary" } }),
        JSON.stringify({
          jsonrpc: "2.0",
          id: "agui-qmut-1",
          result: { clientMutationId: "cm-1", commandId: "cmd_1", sessionId: "s_1", state: "cancelled", revision: 4, seq: 9 },
        }),
      ],
    });
    const bridge = createAguiAcpLaneBridge({
      authorize,
      open: async () => fake.channel,
    });

    const response = await bridge.mutateQueue(
      makeRequest(),
      { agentId: "ag_1", expectedSessionId: "s_1", name: "worker" },
      { action: "cancel", clientMutationId: "cm-1", commandId: "cmd_1", expectedRevision: 3 },
    );

    expect(response.status).toBe(200);
    expect(await response.json()).toEqual({
      clientMutationId: "cm-1",
      commandId: "cmd_1",
      sessionId: "s_1",
      state: "cancelled",
      revision: 4,
      seq: 9,
    });
    // Sent ONLY the single queue mutation request — never answered the permission callback.
    expect(fake.sent).toHaveLength(1);
    expect(JSON.parse(fake.sent[0]!)).toEqual({
      jsonrpc: "2.0",
      id: "agui-qmut-1",
      method: ACP_QUEUE_MUTATE_METHOD,
      params: {
        sessionId: "primary",
        action: "cancel",
        clientMutationId: "cm-1",
        commandId: "cmd_1",
        expectedRevision: 3,
      },
    });
    // Enforces connect + prompt + post-open prompt + pre-disclosure read.
    expect(ops).toEqual(["connect", "prompt", "prompt", "read"]);
    expect(fake.getCloseCount()).toBe(1);
  });

  it("maps queue mutation CAS conflict (-32000) to HTTP 409 preserving structured data", async () => {
    const fake = makeFakeChannel({
      replies: [
        JSON.stringify({
          jsonrpc: "2.0",
          id: "agui-qmut-1",
          error: {
            code: -32000,
            message: "queue mutation conflict",
            data: { error: "revision mismatch", currentRevision: 5 },
          },
        }),
      ],
    });
    const bridge = createAguiAcpLaneBridge({
      authorize: async () => makeAuthority(),
      open: async () => fake.channel,
    });

    const response = await bridge.mutateQueue(
      makeRequest(),
      { agentId: "ag_1", expectedSessionId: "s_1" },
      { action: "edit", clientMutationId: "cm-2", commandId: "cmd_1", expectedRevision: 2, text: "x" },
    );

    expect(response.status).toBe(409);
    expect(await response.json()).toEqual({
      error: "revision mismatch",
      currentRevision: 5,
    });
    expect(fake.getCloseCount()).toBe(1);
  });

  it("translates _nexus/session/send_queued_now sent and not_sent outcomes and refuses unadvertised channels", async () => {
    const sentFake = makeFakeChannel({
      replies: [
        JSON.stringify({ jsonrpc: "2.0", id: "agui-sendnow-1", result: { outcome: "sent" } }),
      ],
    });
    const notSentFake = makeFakeChannel({
      replies: [
        JSON.stringify({
          jsonrpc: "2.0",
          id: "agui-sendnow-2",
          result: { outcome: "not_sent", reason: "no natively queued input is visible" },
        }),
      ],
    });
    const unsupportedFake = makeFakeChannel({
      sendMethods: ["initialize", "session/prompt"],
    });
    const channels = [sentFake.channel, notSentFake.channel, unsupportedFake.channel];
    const bridge = createAguiAcpLaneBridge({
      authorize: async () => makeAuthority(),
      open: async () => channels.shift()!,
    });

    const r1 = await bridge.sendQueuedNow(makeRequest(), { agentId: "ag_1", expectedSessionId: "s_1" });
    expect(r1.status).toBe(200);
    expect(await r1.json()).toEqual({ ok: true, result: { sent: true, outcome: "sent", sessionId: "s_1" } });

    const r2 = await bridge.sendQueuedNow(makeRequest(), { agentId: "ag_1", expectedSessionId: "s_1" });
    expect(r2.status).toBe(200);
    expect(await r2.json()).toEqual({
      ok: true,
      result: {
        sent: false,
        outcome: "not_sent",
        sessionId: "s_1",
        reason: "no natively queued input is visible",
      },
    });

    const r3 = await bridge.sendQueuedNow(makeRequest(), { agentId: "ag_1", expectedSessionId: "s_1" });
    expect(r3.status).toBe(400);
    expect(unsupportedFake.sent).toHaveLength(0);
    expect(unsupportedFake.getCloseCount()).toBe(1);
  });

  it("fails closed on principal change before send or before disclosure without leaking replies", async () => {
    let call = 0;
    const fake = makeFakeChannel({
      replies: [
        JSON.stringify({
          jsonrpc: "2.0",
          id: "agui-qsnap-1",
          result: { sessionId: "s_1", commands: [{ commandId: "secret" }] },
        }),
      ],
    });
    const bridge = createAguiAcpLaneBridge({
      authorize: async () => {
        call += 1;
        // 4th auth check is post-receive disclosure check; simulate principal drift.
        if (call === 4) {
          return makeAuthority({
            caller: { ...BASE_CALLER, principalId: "p_other" } as unknown as AcpChannelAuthority["caller"],
          });
        }
        return makeAuthority();
      },
      open: async () => fake.channel,
    });

    const response = await bridge.snapshotQueue(makeRequest(), { agentId: "ag_1", expectedSessionId: "s_1" });
    expect(response.status).toBe(403);
    const body = await response.json();
    expect(JSON.stringify(body)).not.toContain("secret");
    expect(fake.getCloseCount()).toBe(1);
  });

  it("fails closed on uncorrelated response id, mismatched result sessionId, and authority denial", async () => {
    const wrongId = makeFakeChannel({
      replies: [JSON.stringify({ jsonrpc: "2.0", id: "wrong-id", result: { sessionId: "s_1" } })],
    });
    const wrongSession = makeFakeChannel({
      replies: [JSON.stringify({ jsonrpc: "2.0", id: "agui-qsnap-2", result: { sessionId: "s_other" } })],
    });
    const channels = [wrongId.channel, wrongSession.channel];
    const bridge = createAguiAcpLaneBridge({
      authorize: async () => makeAuthority(),
      open: async () => channels.shift()!,
    });

    expect((await bridge.snapshotQueue(makeRequest(), { agentId: "ag_1", expectedSessionId: "s_1" })).status).toBe(502);
    expect((await bridge.snapshotQueue(makeRequest(), { agentId: "ag_1", expectedSessionId: "s_1" })).status).toBe(502);
    expect(wrongId.getCloseCount()).toBe(1);
    expect(wrongSession.getCloseCount()).toBe(1);

    const deniedBridge = createAguiAcpLaneBridge({
      authorize: async () => {
        throw new AcpAuthorityError(403);
      },
      open: vi.fn(),
    });
    expect((await deniedBridge.sendQueuedNow(makeRequest(), { agentId: "ag_1", expectedSessionId: "s_1" })).status).toBe(403);
  });

  it("aborts hanging receive on timeout and closes late-resolving open channels cleanly", async () => {
    const hanging = makeFakeChannel({
      replies: [() => new Promise<string | null>(() => {})],
    });
    const timeoutBridge = createAguiAcpLaneBridge({
      authorize: async () => makeAuthority(),
      open: async () => hanging.channel,
      timeoutMs: 30,
    });
    const timedOut = await timeoutBridge.sendQueuedNow(makeRequest(), { agentId: "ag_1", expectedSessionId: "s_1" });
    expect(timedOut.status).toBe(504);
    expect(hanging.getCloseCount()).toBe(1);

    // Late-resolving open() after abort must still close the acquired channel.
    const late = makeFakeChannel();
    let resolveOpen!: (ch: DaemonAcpChannel) => void;
    const lateBridge = createAguiAcpLaneBridge({
      authorize: async () => makeAuthority(),
      open: () => new Promise<DaemonAcpChannel>((resolve) => {
        resolveOpen = resolve;
      }),
      timeoutMs: 25,
    });
    const res = await lateBridge.sendQueuedNow(makeRequest(), { agentId: "ag_1", expectedSessionId: "s_1" });
    expect(res.status).toBe(504);
    resolveOpen(late.channel);
    await late.closed;
    expect(late.getCloseCount()).toBe(1);
  });

  it("surfaces unavailable ACP channel as 503 and joins active calls on close()", async () => {
    const unavailBridge = createAguiAcpLaneBridge({
      authorize: async () => makeAuthority(),
      open: async () => {
        throw new AcpChannelError("unavailable");
      },
    });
    expect(
      (await unavailBridge.sendQueuedNow(makeRequest(), { agentId: "ag_1", expectedSessionId: "s_1" })).status,
    ).toBe(503);

    const inflight = makeFakeChannel({
      replies: [() => new Promise<string | null>(() => {})],
    });
    const closeBridge = createAguiAcpLaneBridge({
      authorize: async () => makeAuthority(),
      open: async () => inflight.channel,
    });
    const pending = closeBridge.sendQueuedNow(makeRequest(), { agentId: "ag_1", expectedSessionId: "s_1" });
    await new Promise((r) => setTimeout(r, 10));
    await closeBridge.close();
    const settled = await pending;
    expect(settled.status).toBe(503);
    expect(inflight.getCloseCount()).toBe(1);
  });

  it("holds close() until both deferred open() and deferred late-close barriers finish (timeout and shutdown)", async () => {
    for (const mode of ["timeout-then-shutdown", "shutdown-aborts-open"] as const) {
      let resolveOpen!: (ch: DaemonAcpChannel) => void;
      let closeStartedResolve!: () => void;
      const closeStarted = new Promise<void>((resolve) => {
        closeStartedResolve = resolve;
      });
      let releaseClose!: () => void;
      const closeBarrier = new Promise<void>((resolve) => {
        releaseClose = resolve;
      });
      const sent: string[] = [];
      let closeCount = 0;
      const deferredChannel: DaemonAcpChannel = {
        profile: {
          target: { ...BASE_BINDING },
          sendMethods: ["initialize", "session/prompt", "session/cancel", ACP_SEND_QUEUED_NOW_METHOD],
          limitations: [],
          backend: "structured-bridge",
        },
        async send(raw: string) {
          sent.push(raw);
        },
        async receive() {
          return null;
        },
        async close() {
          closeCount += 1;
          closeStartedResolve();
          await closeBarrier;
        },
      };

      const bridge = createAguiAcpLaneBridge({
        authorize: async () => makeAuthority(),
        open: () => new Promise<DaemonAcpChannel>((resolve) => {
          resolveOpen = resolve;
        }),
        timeoutMs: mode === "timeout-then-shutdown" ? 20 : 5_000,
      });

      const callPromise = bridge.sendQueuedNow(makeRequest(), {
        agentId: "ag_1",
        expectedSessionId: "s_1",
      });

      let shutdownResolved = false;
      let shutdownPromise: Promise<void>;
      if (mode === "timeout-then-shutdown") {
        // Bounded caller response returns 504 while open() is still pending.
        const timedOut = await callPromise;
        expect(timedOut.status).toBe(504);
        shutdownPromise = bridge.close().then(() => {
          shutdownResolved = true;
        });
      } else {
        // Wait until open() has been invoked, then shutdown aborts the pending acquisition.
        await vi.waitFor(() => expect(resolveOpen).toBeDefined());
        shutdownPromise = bridge.close().then(() => {
          shutdownResolved = true;
        });
        const aborted = await callPromise;
        expect(aborted.status).toBe(503);
      }

      // Barrier 1: shutdown MUST stay pending while raw open() is still outstanding.
      await new Promise((r) => setTimeout(r, 20));
      expect(shutdownResolved).toBe(false);
      expect(closeCount).toBe(0);

      // Release open() — late channel enters close() behind barrier 2.
      resolveOpen(deferredChannel);
      await closeStarted;
      await new Promise((r) => setTimeout(r, 20));
      expect(closeCount).toBe(1);
      expect(shutdownResolved).toBe(false);

      // Release barrier 2 — shutdown now joins and resolves cleanly.
      releaseClose();
      await shutdownPromise;
      expect(shutdownResolved).toBe(true);
      expect(closeCount).toBe(1);
      expect(sent).toEqual([]);
    }
  });

  it("joins deferred channel close on ordinary post-acquisition cancellation without sending cancel", async () => {
    let closeStartedResolve!: () => void;
    const closeStarted = new Promise<void>((resolve) => {
      closeStartedResolve = resolve;
    });
    let releaseClose!: () => void;
    const closeBarrier = new Promise<void>((resolve) => {
      releaseClose = resolve;
    });
    const sent: string[] = [];
    let closeCount = 0;
    const channel: DaemonAcpChannel = {
      profile: {
        target: { ...BASE_BINDING },
        sendMethods: ["initialize", "session/prompt", "session/cancel", ACP_SEND_QUEUED_NOW_METHOD],
        limitations: [],
        backend: "structured-bridge",
      },
      async send(raw: string) {
        sent.push(raw);
      },
      async receive() {
        return new Promise<string | null>(() => {});
      },
      async close() {
        closeCount += 1;
        closeStartedResolve();
        await closeBarrier;
      },
    };

    const bridge = createAguiAcpLaneBridge({
      authorize: async () => makeAuthority(),
      open: async () => channel,
    });
    const callerAbort = new AbortController();
    let callSettled = false;
    const callPromise = bridge
      .sendQueuedNow(makeRequest(), { agentId: "ag_1", expectedSessionId: "s_1" }, callerAbort.signal)
      .then((res) => {
        callSettled = true;
        return res;
      });

    await vi.waitFor(() => expect(sent).toHaveLength(1));
    callerAbort.abort();
    await closeStarted;

    let shutdownResolved = false;
    const shutdownPromise = bridge.close().then(() => {
      shutdownResolved = true;
    });

    await new Promise((r) => setTimeout(r, 20));
    expect(callSettled).toBe(false);
    expect(shutdownResolved).toBe(false);
    expect(closeCount).toBe(1);

    releaseClose();
    const res = await callPromise;
    await shutdownPromise;
    expect(res.status).toBe(504);
    expect(shutdownResolved).toBe(true);
    expect(closeCount).toBe(1);
    // Only the initial send_queued_now was sent; cancellation never synthesizes session/cancel.
    expect(sent).toHaveLength(1);
    expect(JSON.parse(sent[0]!).method).toBe(ACP_SEND_QUEUED_NOW_METHOD);
  });
});

describe("T-1234: AG-UI send_now over the ACP lane bridge", () => {
  it("asks for operator-control authority, never prompt authority", async () => {
    const operations: AcpAuthorityOperation[] = [];
    const fake = makeFakeChannel({
      replies: [JSON.stringify({ jsonrpc: "2.0", id: "agui-sendnow-1", result: { outcome: "sent" } })],
    });
    const bridge = createAguiAcpLaneBridge({
      authorize: async (_request, _selector, operation) => { operations.push(operation); return makeAuthority(); },
      open: async () => fake.channel,
    });
    expect((await bridge.sendQueuedNow(makeRequest(), { agentId: "ag_1", expectedSessionId: "s_1" })).status).toBe(200);
    expect(operations).toContain("operator-control");
    expect(operations).not.toContain("prompt");
  });
});
