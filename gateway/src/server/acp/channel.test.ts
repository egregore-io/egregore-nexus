import { createServer } from "node:http";
import { WebSocket } from "ws";
import { createAcpWebSocketTransport } from "./channel";
import { AcpAuthorityError, type AcpAuthorityOperation } from "./authority";
import type { DaemonAcpChannel } from "./daemonChannel";
import type { AcpContextWiring } from "./contextWiring";
import type { GatewayCallerIdentity } from "../api/http";

const binding = { agentId: "a", runtimeId: "r", sessionId: "s" };
const caller: GatewayCallerIdentity = { name: "owner", project: "default", credentialFacet: "machine", tokenId: "token", principalId: "owner" };
const prompt = '{"jsonrpc":"2.0","id":9223372036854775807,"method":"session/prompt","params":{"sessionId":"primary","prompt":[]}}';
const result = '{"jsonrpc":"2.0","id":9223372036854775807,"result":{"stopReason":"end_turn","value":9007199254740993}}';
async function fixture(options: { deny?: boolean; holdAuth?: boolean; holdOpen?: Promise<void>; closeError?: boolean; abortAware?: boolean; backend?: "native-acp" | "structured-bridge"; context?: AcpContextWiring } = {}) {
  const operations: AcpAuthorityOperation[] = []; const sent: string[] = []; let closeCount = 0;
  let denied = options.deny ?? false; let changed = false;
  const outbound: string[] = []; let receiving: ((raw: string | null) => void) | undefined;
  const backend: DaemonAcpChannel = {
    profile: { target: { ...binding, conversationId: "primary" }, backend: options.backend ?? "native-acp", sendMethods: ["initialize", "session/prompt", "session/cancel"], limitations: [] },
    async send(raw) { sent.push(raw); },
    async receive() { if (outbound.length) return outbound.shift()!; return new Promise(resolve => { receiving = resolve; }); },
    async close() { closeCount++; receiving?.(null); receiving = undefined; if (options.closeError) throw new Error("private backend close failure"); },
  };
  const open = vi.fn(async (..._args: unknown[]) => { await options.holdOpen; return backend; });
  const transport = createAcpWebSocketTransport({
    authorize: async (_request, selector, operation, signal) => {
      if (options.abortAware) signal?.throwIfAborted();
      operations.push(operation);
      if (options.holdAuth) await new Promise(() => {});
      if (denied) throw new AcpAuthorityError(403);
      if (selector.agentId !== binding.agentId || selector.sessionId !== binding.sessionId) throw new AcpAuthorityError(404);
      return { caller: { ...caller, ...(changed ? { tokenId: "other" } : {}) }, binding };
    }, open, ...(options.context ? { context: options.context } : {}),
  });
  const server = createServer();
  server.on("upgrade", (req, socket, head) => {
    const request = new Request(`http://${req.headers.host}${req.url}`, { headers: req.headers as Record<string, string> });
    void transport.upgrade(req, socket, head, request);
  });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  const address = server.address() as { port: number }; const url = `ws://127.0.0.1:${address.port}/api/v1/agents/a/acp?expectedSessionId=s`;
  const clients = new Set<WebSocket>();
  const client = async (suffix?: string) => {
    const ws = new WebSocket(suffix ?? url); clients.add(ws); ws.on("error", () => {});
    const messages: string[] = []; ws.on("message", data => messages.push(data.toString()));
    await new Promise<void>((resolve, reject) => { ws.once("open", resolve); ws.once("error", reject); });
    return { ws, messages };
  };
  return { transport, server, url, client, operations, sent, open, closes: () => closeCount,
    deny: () => { denied = true; }, change: () => { changed = true; },
    emit: (raw: string) => { if (receiving) { const read = receiving; receiving = undefined; read(raw); } else outbound.push(raw); },
    close: async () => {
      try { await transport.close(); } finally {
        for (const ws of clients) ws.terminate(); await new Promise<void>(resolve => server.close(() => resolve()));
      }
    },
  };
}

describe("custom public ACP WebSocket transport", () => {
  it("passes explicit bootstrap intent and checks admin/create instead of ordinary fallback", async () => {
    const fx = await fixture();
    try {
      const { ws, messages } = await fx.client(fx.url + '&intent=initial-launch-authentication');
      expect(fx.open.mock.calls[0]?.[3]).toBe('initial-launch-authentication');
      const helper = '{"jsonrpc":"2.0","id":-0,"method":"_nexus/resume_initial_launch","params":{}}';
      ws.send(helper); await vi.waitFor(() => expect(fx.sent).toEqual([helper]));
      fx.emit('{"jsonrpc":"2.0","id":0,"result":{"nativeSessionCreated":true,"agentPromoted":true}}');
      await vi.waitFor(() => expect(messages).toHaveLength(1));
      expect(fx.operations).toEqual(['bootstrap', 'bootstrap', 'bootstrap-create', 'bootstrap']);
    } finally { await fx.close(); }
  });
  it.each(['', 'primary', 'initial-launch-authentication&intent=initial-launch-authentication'])('rejects invalid/duplicate bootstrap intent %s before backend', async intent => {
    const fx=await fixture();
    try { await expect(fx.client(fx.url+'&intent='+intent)).rejects.toThrow(); expect(fx.open).not.toHaveBeenCalled(); }
    finally { await fx.close(); }
  });
  it("forwards exact raw request/result and applies direction-specific authority", async () => {
    const fx = await fixture();
    try {
      const { ws, messages } = await fx.client(); ws.send(prompt);
      await vi.waitFor(() => expect(fx.sent).toEqual([prompt]));
      fx.emit(result); await vi.waitFor(() => expect(messages).toEqual([result]));
      expect(fx.operations).toEqual(["connect", "connect", "prompt", "read"]);
    } finally { await fx.close(); }
  });
  it("requires operator-control authority for _nexus/session/send_queued_now and prompt authority for _nexus/session/background_task", async () => {
    const fx = await fixture();
    try {
      const sendNow = '{"jsonrpc":"2.0","id":"now","method":"_nexus/session/send_queued_now","params":{"sessionId":"primary"}}';
      const backgroundTask = '{"jsonrpc":"2.0","id":"bg","method":"_nexus/session/background_task","params":{"sessionId":"primary"}}';
      const { ws } = await fx.client(); ws.send(sendNow); ws.send(backgroundTask);
      await vi.waitFor(() => expect(fx.sent).toEqual([sendNow, backgroundTask]));
      // T-1234: send-now is an operator control, never ordinary prompt authority.
      expect(fx.operations).toEqual(["connect", "connect", "operator-control", "prompt"]);
    } finally { await fx.close(); }
  });
  it("requires read authority for _nexus/session/queue/snapshot and prompt authority for _nexus/session/queue/mutate", async () => {
    const fx = await fixture();
    try {
      const snap = '{"jsonrpc":"2.0","id":"q1","method":"_nexus/session/queue/snapshot","params":{"sessionId":"primary"}}';
      const mutate = '{"jsonrpc":"2.0","id":"q2","method":"_nexus/session/queue/mutate","params":{"sessionId":"primary","action":"cancel","clientMutationId":"m1","commandId":"c1","expectedRevision":1}}';
      const { ws } = await fx.client(); ws.send(snap); ws.send(mutate);
      await vi.waitFor(() => expect(fx.sent).toEqual([snap, mutate]));
      expect(fx.operations).toEqual(["connect", "connect", "read", "prompt"]);
    } finally { await fx.close(); }
  });
  it("passes permission callback and exact answer while prompt remains outstanding", async () => {
    const fx = await fixture();
    try {
      const { ws, messages } = await fx.client(); ws.send(prompt); await vi.waitFor(() => expect(fx.sent).toHaveLength(1));
      const callback = '{"jsonrpc":"2.0","id":"callback","method":"session/request_permission","params":{"sessionId":"primary","toolCall":{"toolCallId":"t"},"options":[]}}';
      fx.emit(callback); await vi.waitFor(() => expect(messages).toEqual([callback]));
      const answer = '{"jsonrpc":"2.0","id":"callback","result":{"outcome":{"outcome":"cancelled"}}}'; ws.send(answer);
      await vi.waitFor(() => expect(fx.sent).toEqual([prompt, answer]));
      expect(fx.operations).toEqual(["connect", "connect", "prompt", "respond", "respond"]);
    } finally { await fx.close(); }
  });
  it("rejects upgrade authorization before attaching a backend", async () => {
    const fx = await fixture({ deny: true });
    try { await expect(fx.client()).rejects.toThrow(); expect(fx.open).not.toHaveBeenCalled(); }
    finally { await fx.close(); }
  });
  it.each(["?expectedSessionId=wrong", "", "?expectedSessionId=s&token=secret", "?expectedSessionId=s&expectedSessionId=other"])("fails invalid/foreign selector %s", async query => {
    const fx = await fixture();
    try { await expect(fx.client(fx.url.split("?")[0] + query)).rejects.toThrow(); expect(fx.open).not.toHaveBeenCalled(); }
    finally { await fx.close(); }
  });
  it("rereads authority before the next input and does not silently change principal", async () => {
    const fx = await fixture();
    try {
      const { ws } = await fx.client(); fx.change(); ws.send(prompt);
      await vi.waitFor(() => expect(ws.readyState).toBe(WebSocket.CLOSED)); expect(fx.sent).toEqual([]);
    } finally { await fx.close(); }
  });
  it("rereads authorization before native output disclosure", async () => {
    const fx = await fixture();
    try {
      const { ws, messages } = await fx.client(); fx.deny(); fx.emit(result);
      await vi.waitFor(() => expect(ws.readyState).toBe(WebSocket.CLOSED)); expect(messages).toEqual([]);
    } finally { await fx.close(); }
  });
  it("rejects duplicate in-flight request IDs without forwarding them twice", async () => {
    const fx = await fixture();
    try {
      const { ws } = await fx.client(); ws.send(prompt); ws.send(prompt);
      await vi.waitFor(() => expect(ws.readyState).toBe(WebSocket.CLOSED)); expect(fx.sent).toHaveLength(1);
    } finally { await fx.close(); }
  });
  it("rejects binary input rather than interpreting it as text ACP", async () => {
    const fx = await fixture();
    try {
      const { ws } = await fx.client(); ws.send(Buffer.from(prompt));
      await vi.waitFor(() => expect(ws.readyState).toBe(WebSocket.CLOSED)); expect(fx.sent).toEqual([]);
    } finally { await fx.close(); }
  });
  it("joins active backend close without native cancel/replay", async () => {
    const fx = await fixture();
    try {
      const { ws } = await fx.client(); await fx.transport.close();
      await vi.waitFor(() => expect(ws.readyState).toBe(WebSocket.CLOSED)); expect(fx.closes()).toBe(1); expect(fx.sent).toEqual([]);
      await fx.transport.close(); expect(fx.closes()).toBe(1);
    } finally { await fx.close(); }
  });
  it("aborts held pre-upgrade authorization and never performs a late upgrade", async () => {
    const fx = await fixture({ holdAuth: true });
    try {
      const opening = fx.client(); const rejected = expect(opening).rejects.toThrow();
      await vi.waitFor(() => expect(fx.operations).toEqual(["connect"]));
      await fx.transport.close(); await rejected; expect(fx.open).not.toHaveBeenCalled();
    } finally { await fx.close(); }
  });
  it("revalidates a delayed acquired backend before completing the upgrade", async () => {
    let release!: () => void; const holdOpen = new Promise<void>(resolve => { release = resolve; });
    const fx = await fixture({ holdOpen });
    try {
      const opening = fx.client(); const denied = expect(opening).rejects.toThrow();
      await vi.waitFor(() => expect(fx.open).toHaveBeenCalledOnce()); fx.deny(); release(); await denied;
      expect(fx.closes()).toBe(1); expect(fx.sent).toEqual([]);
    } finally { release(); await fx.close(); }
  });
  it("surfaces failed owned-backend close instead of declaring shutdown joined", async () => {
    const fx = await fixture({ closeError: true });
    try {
      await fx.client(); await expect(fx.transport.close()).rejects.toThrow("shutdown failed");
    } finally { await expect(fx.close()).rejects.toThrow("shutdown failed"); }
  });
  it("does not orphan an authorizer rejection when a queued native receive races shutdown", async () => {
    const errors: unknown[] = []; const error = (value: unknown) => errors.push(value);
    process.on("unhandledRejection", error); const fx = await fixture({ abortAware: true });
    try {
      await fx.client(); fx.emit(result); await fx.transport.close();
      await new Promise(resolve => setImmediate(resolve)); expect(errors).toEqual([]);
    } finally { await fx.close(); process.off("unhandledRejection", error); }
  });
  it("allows structured-bridge without descriptorSeam when context aliases are enabled while keeping namespaces isolated", async () => {
    const attach = vi.fn(() => { throw new Error("must not attach descriptor wiring without seam"); });
    const context = { attach } as unknown as AcpContextWiring;
    const fx = await fixture({ backend: "structured-bridge", context });
    try {
      const { ws, messages } = await fx.client();
      expect(attach).not.toHaveBeenCalled();
      // Normal prompt traffic works.
      ws.send(prompt);
      await vi.waitFor(() => expect(fx.sent).toEqual([prompt]));
      // Backend-spoofed _nexus/internal/* and _nexus/context/* are dropped without reaching WS.
      fx.emit('{"jsonrpc":"2.0","method":"_nexus/internal/context_descriptor","params":{}}');
      fx.emit('{"jsonrpc":"2.0","method":"_nexus/context/alias","params":{}}');
      fx.emit(result);
      await vi.waitFor(() => expect(messages).toEqual([result]));
      // Client _nexus/context/resolve is answered locally with uniform -32003, never forwarded to Core.
      ws.send('{"jsonrpc":"2.0","id":42,"method":"_nexus/context/resolve","params":{"alias":"x"}}');
      await vi.waitFor(() => expect(messages).toHaveLength(2));
      expect(JSON.parse(messages[1]!)).toEqual({
        jsonrpc: "2.0", id: 42, error: { code: -32003, message: "ACP context alias unavailable" },
      });
      expect(fx.sent).toEqual([prompt]);
      // Client _nexus/internal/* remains a protocol violation and closes the channel.
      ws.send('{"jsonrpc":"2.0","id":43,"method":"_nexus/internal/context_descriptor","params":{}}');
      await vi.waitFor(() => expect(ws.readyState).toBe(WebSocket.CLOSED));
      expect(fx.sent).toEqual([prompt]);
    } finally { await fx.close(); }
  });
  it("still refuses native-acp without descriptorSeam when context aliases are enabled", async () => {
    const context = { attach: vi.fn() } as unknown as AcpContextWiring;
    const fx = await fixture({ backend: "native-acp", context });
    try {
      await expect(fx.client()).rejects.toThrow();
      expect(fx.closes()).toBe(1);
    } finally { await fx.close(); }
  });
});
