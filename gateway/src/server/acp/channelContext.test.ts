// @vitest-environment node
import { afterEach, describe, expect, it, vi } from "vitest";
import { createServer } from "node:http";
import { mkdtempSync, rmSync } from "node:fs";
import { mkdtemp as mkdtempAsync, rm as rmAsync, writeFile as writeFileAsync } from "node:fs/promises";
import net from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { randomUUID } from "node:crypto";
import type { Client } from "@libsql/client";
import { WebSocket } from "ws";
import { createAcpWebSocketTransport, type AcpWebSocketOptions } from "./channel";
import { AcpAuthorityError, type AcpAuthorityOperation } from "./authority";
import type { DaemonAcpChannel } from "./daemonChannel";
import type { DaemonIpcRequest } from "../daemon/ipc";
import type { GatewayCallerIdentity } from "../api/http";
import { createGatewayStore } from "../store/client";
import { initializeAcpContextStore } from "./contextStore";
import { makeAcpContextWiring, type AcpContextWiring, type AcpContextWiringDeps } from "./contextWiring";
import { makeAcpSessionRegistry, type AcpNativeContextDescriptor } from "./sessionRegistry";
import { parseAcpWire } from "./wire";

const clients: Client[] = []; const directories: string[] = [];
afterEach(() => { for (const db of clients.splice(0)) db.close(); for (const d of directories.splice(0)) rmSync(d, { recursive: true, force: true }); });

const NC = "b_0123456789abcdef0123456789abcdef";
const binding = { agentId: "a", runtimeId: "r", sessionId: "s" };
const caller: GatewayCallerIdentity = { name: "owner", project: "default", credentialFacet: "machine", tokenId: "token", principalId: "owner" };
const owner = { namespace: "human" as const, id: `h_${"1".repeat(24)}`, project: "default" };
const newSession = '{"jsonrpc":"2.0","id":9007199254740993,"method":"session/new","params":{"cwd":"/w","mcpServers":[]}}';
const descriptor = '{"jsonrpc":"2.0","method":"_nexus/internal/context_descriptor","params":{"version":1,"publicSessionId":"context-1","nativeContextId":"native-root","nativeConnection":"' + NC + '","backendId":"claude","provenance":"native-session-new","responseId":9007199254740993}}';
const created = '{"jsonrpc":"2.0", "id":9007199254740993,"result":{"sessionId":"context-1","opaque":900719925474099312345678901234567890}}';
const prompt = '{"jsonrpc":"2.0","id":2,"method":"session/prompt","params":{"sessionId":"context-1","prompt":[]}}';
const prompted = '{"jsonrpc":"2.0","id":2,"result":{"stopReason":"end_turn"}}';
const settle = () => new Promise(resolve => setTimeout(resolve, 20));

function wiringDeps(db: Client = {} as Client, storeInstanceId = "aci_11111111-1111-4111-8111-111111111111", makeRegistry?: AcpContextWiringDeps["makeRegistry"]) {
  const logs: string[] = [];
  const value: AcpContextWiringDeps = {
    db, storeInstanceId, log: code => { logs.push(code); },
    resolveOwner: async (_request, target) => ({ owner, binding: { ...target } }),
    state: async () => ({ version: 1, binding, backend: "acp", revision: 0, initialize: null, session: null, methods: [], nativeConnection: NC }),
    ...(makeRegistry ? { makeRegistry } : {}),
  };
  return { value, logs };
}
function heldRegistry(fail = false) {
  let release!: () => void; const gate = new Promise<void>(resolve => { release = resolve; });
  const register = vi.fn(async (_descriptor: AcpNativeContextDescriptor) => { await gate; if (fail) throw new Error("private failure"); return `acp_${randomUUID()}`; });
  const make = (() => Object.freeze({ register, resolve: vi.fn() })) as unknown as typeof makeAcpSessionRegistry;
  return { register, make, release: () => release() };
}
/** Observes every disclosure the wiring attempts through the channel's single writer. */
function observed(wiring: AcpContextWiring) {
  const emits: string[] = [];
  const context = Object.freeze({ attach: (host: Parameters<AcpContextWiring["attach"]>[0]) => wiring.attach({ ...host,
    emit: async (raw: string, optional: boolean, proof?: () => Promise<void>) => { emits.push(raw); await host.emit(raw, optional, proof); } }) }) as AcpContextWiring;
  return { emits, context };
}
async function store() {
  const dir = mkdtempSync(join(tmpdir(), "nexus-acp-channel-context-")); directories.push(dir);
  const db = await createGatewayStore({ url: `file:${join(dir, "gateway.db")}` }); clients.push(db);
  return { db, storeInstanceId: await initializeAcpContextStore(db) };
}

async function fixture(options: { context?: AcpContextWiring; seam?: boolean; open?: AcpWebSocketOptions["open"]; nexusHome?: string } = {}) {
  const operations: AcpAuthorityOperation[] = []; const sent: string[] = []; let closes = 0; let denied = false;
  const outbound: string[] = []; let receiving: ((raw: string | null) => void) | undefined;
  const backend: DaemonAcpChannel = {
    profile: { target: { ...binding, conversationId: "primary" }, backend: "native-acp", sendMethods: [], limitations: [],
      ...(options.seam === false ? {} : { descriptorSeam: { nativeConnection: NC, backendId: "claude" } }) },
    async send(raw) { sent.push(raw); },
    async receive() { if (outbound.length) return outbound.shift()!; return new Promise(resolve => { receiving = resolve; }); },
    async close() { closes++; receiving?.(null); receiving = undefined; },
  };
  const open = vi.fn(options.open ?? (async () => backend));
  const transport = createAcpWebSocketTransport({
    authorize: async (_request, selector, operation) => {
      operations.push(operation);
      if (denied) throw new AcpAuthorityError(403);
      if (selector.agentId !== binding.agentId || selector.sessionId !== binding.sessionId) throw new AcpAuthorityError(404);
      return { caller, binding };
    },
    ...(options.nexusHome ? { nexusHome: options.nexusHome } : { open }),
    ...(options.context ? { context: options.context } : {}),
  });
  const server = createServer();
  server.on("upgrade", (req, socket, head) => {
    void transport.upgrade(req, socket, head, new Request(`http://${req.headers.host}${req.url}`, { headers: req.headers as Record<string, string> }));
  });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  const url = `ws://127.0.0.1:${(server.address() as { port: number }).port}/api/v1/agents/a/acp?expectedSessionId=s`;
  const sockets = new Set<WebSocket>();
  const client = async (suffix = "") => {
    const ws = new WebSocket(url + suffix); sockets.add(ws); ws.on("error", () => {});
    const messages: string[] = []; ws.on("message", data => messages.push(data.toString()));
    await new Promise<void>((resolve, reject) => { ws.once("open", resolve); ws.once("error", reject); });
    return { ws, messages };
  };
  return { transport, client, operations, sent, open, closes: () => closes, deny: () => { denied = true; },
    emit: (raw: string) => { if (receiving) { const read = receiving; receiving = undefined; read(raw); } else outbound.push(raw); },
    close: async () => { try { await transport.close(); } finally { for (const ws of sockets) ws.terminate(); await new Promise<void>(resolve => server.close(() => resolve())); } },
  };
}
const neverLeaks = (messages: string[]) => { for (const raw of messages) expect(raw).not.toMatch(/_nexus\/internal|native-root|native-session-new|b_0123/); };

describe("flag-on ACP channel context seam", () => {
  it("never forwards the descriptor and forwards the response byte-identical and immediately while registration is held", async () => {
    const registry = heldRegistry(); const deps = wiringDeps(undefined, undefined, registry.make);
    const fx = await fixture({ context: makeAcpContextWiring(deps.value) });
    try {
      const { ws, messages } = await fx.client();
      ws.send(newSession); await vi.waitFor(() => expect(fx.sent).toEqual([newSession]));
      fx.emit(descriptor); fx.emit(created);
      await vi.waitFor(() => expect(messages).toEqual([created]));
      await vi.waitFor(() => expect(registry.register).toHaveBeenCalledOnce());
      // Prompt path is unaffected while the database is held.
      ws.send(prompt); await vi.waitFor(() => expect(fx.sent).toEqual([newSession, prompt]));
      fx.emit(prompted); await vi.waitFor(() => expect(messages).toEqual([created, prompted]));
      registry.release();
      await vi.waitFor(() => expect(messages).toHaveLength(3));
      expect(JSON.parse(messages[2]!)).toEqual({ jsonrpc: "2.0", method: "_nexus/context/alias", params: { sessionId: "context-1", alias: expect.stringMatching(/^acp_/) } });
      neverLeaks(messages); expect(fx.sent).toEqual([newSession, prompt]);
    } finally { await fx.close(); }
  });

  it("sends no alias and never retries after registry failure, keeping the prompt path", async () => {
    const registry = heldRegistry(true); const deps = wiringDeps(undefined, undefined, registry.make);
    const fx = await fixture({ context: makeAcpContextWiring(deps.value) });
    try {
      const { ws, messages } = await fx.client();
      ws.send(newSession); await vi.waitFor(() => expect(fx.sent).toHaveLength(1)); fx.emit(descriptor); fx.emit(created);
      await vi.waitFor(() => expect(messages).toEqual([created])); registry.release();
      await vi.waitFor(() => expect(deps.logs).toContain("acp_context_registration_failed"));
      ws.send(prompt); await vi.waitFor(() => expect(fx.sent).toEqual([newSession, prompt])); fx.emit(prompted);
      await vi.waitFor(() => expect(messages).toEqual([created, prompted]));
      await settle(); expect(registry.register).toHaveBeenCalledOnce(); expect(messages).toEqual([created, prompted]);
    } finally { await fx.close(); }
  });

  it("discloses nothing when channel authority is lost mid-registration", async () => {
    const { db, storeInstanceId } = await store(); const deps = wiringDeps(db, storeInstanceId);
    let calls = 0;
    deps.value = { ...deps.value, state: async () => { if (++calls === 2) fx.deny(); return { version: 1, binding, backend: "acp", revision: 0, initialize: null, session: null, methods: [], nativeConnection: NC }; } };
    const fx = await fixture({ context: makeAcpContextWiring(deps.value) });
    try {
      const { ws, messages } = await fx.client();
      ws.send(newSession); await vi.waitFor(() => expect(fx.sent).toHaveLength(1)); fx.emit(descriptor); fx.emit(created);
      await vi.waitFor(() => expect(deps.logs).toContain("acp_context_registration_failed"));
      await settle(); expect(messages).toEqual([created]); expect(fx.sent).toEqual([newSession]);
    } finally { await fx.close(); }
  });

  it("close joins a held registration and nothing is disclosed after close", async () => {
    const registry = heldRegistry(); const deps = wiringDeps(undefined, undefined, registry.make);
    const seen = observed(makeAcpContextWiring(deps.value)); const fx = await fixture({ context: seen.context });
    try {
      const { ws, messages } = await fx.client();
      ws.send(newSession); await vi.waitFor(() => expect(fx.sent).toHaveLength(1)); fx.emit(descriptor); fx.emit(created);
      await vi.waitFor(() => expect(registry.register).toHaveBeenCalledOnce());
      let joined = false; const closing = fx.transport.close().then(() => { joined = true; });
      await settle(); expect(joined).toBe(false);
      registry.release(); await closing;
      expect(seen.emits).toEqual([]); expect(messages).toEqual([created]); expect(ws.readyState).not.toBe(WebSocket.OPEN);
    } finally { await fx.close(); }
  });

  it.each([
    '{"jsonrpc":"2.0","id":1,"method":"_nexus/internal/context_descriptor","params":{}}',
    '{"jsonrpc":"2.0","method":"_nexus/internal/context_descriptor","params":{"responseId":1}}',
    '{"jsonrpc":"2.0","id":"x","method":"_nexus/internal/anything"}',
  ])("refuses client reserved-prefix injection %s without forwarding", async raw => {
    const fx = await fixture({ context: makeAcpContextWiring(wiringDeps().value) });
    try {
      const { ws, messages } = await fx.client(); ws.send(raw);
      await vi.waitFor(() => expect(ws.readyState).toBe(WebSocket.CLOSED));
      expect(fx.sent).toEqual([]); expect(messages).toEqual([]);
    } finally { await fx.close(); }
  });

  it("resolves aliases locally under read authority without forwarding to Core", async () => {
    const { db, storeInstanceId } = await store(); const fx = await fixture({ context: makeAcpContextWiring(wiringDeps(db, storeInstanceId).value) });
    try {
      const { ws, messages } = await fx.client();
      ws.send(newSession); await vi.waitFor(() => expect(fx.sent).toHaveLength(1)); fx.emit(descriptor); fx.emit(created);
      await vi.waitFor(() => expect(messages).toHaveLength(2));
      const alias = JSON.parse(messages[1]!).params.alias as string;
      const before = fx.operations.length;
      ws.send(`{"jsonrpc":"2.0","id":-0,"method":"_nexus/context/resolve","params":{"alias":"${alias}"}}`);
      await vi.waitFor(() => expect(messages).toHaveLength(3));
      expect(messages[2]).toMatch(new RegExp(`^\\{"jsonrpc":"2.0","id":-0,"result":\\{"alias":"${alias}","agentId":"a","backendId":"claude","createdAt":\\d+\\}\\}$`));
      expect(fx.operations[before]).toBe("read");
      ws.send('{"jsonrpc":"2.0","id":"u","method":"_nexus/context/resolve","params":{"alias":"acp_11111111-1111-4111-8111-111111111111"}}');
      await vi.waitFor(() => expect(messages).toHaveLength(4));
      expect(messages[3]).toBe('{"jsonrpc":"2.0","id":"u","error":{"code":-32003,"message":"ACP context alias unavailable"}}');
      neverLeaks(messages); expect(fx.sent).toEqual([newSession]);
    } finally { await fx.close(); }
  });

  it("resolves an own alias on a fresh channel that never sends session/new", async () => {
    const { db, storeInstanceId } = await store(); const fx = await fixture({ context: makeAcpContextWiring(wiringDeps(db, storeInstanceId).value) });
    try {
      const first = await fx.client();
      first.ws.send(newSession); await vi.waitFor(() => expect(fx.sent).toHaveLength(1)); fx.emit(descriptor); fx.emit(created);
      await vi.waitFor(() => expect(first.messages).toHaveLength(2));
      const alias = JSON.parse(first.messages[1]!).params.alias as string;
      first.ws.close(); await vi.waitFor(() => expect(fx.closes()).toBe(1));
      const fresh = await fx.client(); const before = fx.operations.length;
      fresh.ws.send(`{"jsonrpc":"2.0","id":7,"method":"_nexus/context/resolve","params":{"alias":"${alias}"}}`);
      await vi.waitFor(() => expect(fresh.messages).toHaveLength(1));
      expect(JSON.parse(fresh.messages[0]!)).toEqual({ jsonrpc: "2.0", id: 7, result: { alias, agentId: "a", backendId: "claude", createdAt: expect.any(Number) } });
      // Nothing reached Core from the fresh channel, and it never needed create authority.
      expect(fx.sent).toEqual([newSession]); expect(fx.operations.slice(before)).not.toContain("create");
      neverLeaks(fresh.messages);
    } finally { await fx.close(); }
  });

  it("refuses a local resolve whose id collides with an outstanding forwarded request", async () => {
    const fx = await fixture({ context: makeAcpContextWiring(wiringDeps().value) });
    try {
      const { ws } = await fx.client(); ws.send(prompt); await vi.waitFor(() => expect(fx.sent).toEqual([prompt]));
      ws.send('{"jsonrpc":"2.0","id":2,"method":"_nexus/context/resolve","params":{"alias":"acp_x"}}');
      await vi.waitFor(() => expect(ws.readyState).toBe(WebSocket.CLOSED)); expect(fx.sent).toEqual([prompt]);
    } finally { await fx.close(); }
  });

  it("fails closed when an opened channel lacks the confirmed seam", async () => {
    const fx = await fixture({ context: makeAcpContextWiring(wiringDeps().value), seam: false });
    try { await expect(fx.client()).rejects.toThrow(); expect(fx.closes()).toBe(1); expect(fx.sent).toEqual([]); }
    finally { await fx.close(); }
  });

  it("keeps initial-launch channels working without a seam, forwarding everything as before", async () => {
    const fx = await fixture({ context: makeAcpContextWiring(wiringDeps().value), seam: false });
    try {
      const { ws, messages } = await fx.client("&intent=initial-launch-authentication");
      const resolve = '{"jsonrpc":"2.0","id":1,"method":"_nexus/context/resolve","params":{"alias":"acp_x"}}';
      ws.send(resolve); await vi.waitFor(() => expect(fx.sent).toEqual([resolve]));
      fx.emit('{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"Method not found"}}');
      await vi.waitFor(() => expect(messages).toHaveLength(1));
    } finally { await fx.close(); }
  });
});

/**
 * Holds the completion callback of server-side ws.send for matching frames. The bytes still go
 * out; the channel's single writer just sees that write as in flight, so later frames queue.
 */
function heldSends(match: (raw: string) => boolean) {
  const original = WebSocket.prototype.send;
  const held: (() => void)[] = []; const sent: string[] = [];
  type Send = (this: WebSocket, data: unknown, options: unknown, cb?: (error?: Error) => void) => void;
  const spy = vi.spyOn(WebSocket.prototype, "send").mockImplementation(function (this: WebSocket, data: unknown, options: unknown, cb?: (error?: Error) => void) {
    const send = original as unknown as Send;
    if (!(this as unknown as { _isServer?: boolean })._isServer) return send.call(this, data, options, cb);
    const raw = String(data); sent.push(raw);
    if (!match(raw)) return send.call(this, data, options, cb);
    send.call(this, data, options, error => { held.push(() => cb?.(error)); });
  } as never);
  return { held, sent, release: () => { for (const done of held.splice(0)) done(); }, restore: () => spy.mockRestore() };
}
/** One macrotask: every promise continuation already scheduled has run. Not a timed wait. */
const tick = () => new Promise<void>(resolve => setImmediate(resolve));

describe("drain-time disclosure fence on the single egress writer", () => {
  let hold: ReturnType<typeof heldSends> | undefined;
  afterEach(() => { hold?.restore(); hold = undefined; });
  const state = (connection: () => string) => async () => ({ version: 1, binding, backend: "acp", revision: 0, initialize: null, session: null, methods: [], nativeConnection: connection() });
  /** session/new answered and registration held; then a prompt result whose write is held. */
  async function heldBehindPrompt(fx: Awaited<ReturnType<typeof fixture>>) {
    const client = await fx.client();
    client.ws.send(newSession); await vi.waitFor(() => expect(fx.sent).toHaveLength(1)); fx.emit(descriptor); fx.emit(created);
    await vi.waitFor(() => expect(client.messages).toEqual([created]));
    hold = heldSends(raw => raw === prompted);
    client.ws.send(prompt); await vi.waitFor(() => expect(fx.sent).toHaveLength(2)); fx.emit(prompted);
    await vi.waitFor(() => expect(hold!.held).toHaveLength(1));
    return client;
  }
  const closedWith = async (fx: Awaited<ReturnType<typeof fixture>>, client: { ws: WebSocket; messages: string[] }, expected: string[]) => {
    // Whichever comes first: the channel closing, or any frame beyond the expected ones.
    await vi.waitFor(() => expect(client.ws.readyState === WebSocket.CLOSED || client.messages.length > expected.length).toBe(true));
    expect(client.messages).toEqual(expected);
    await vi.waitFor(() => expect(client.ws.readyState).toBe(WebSocket.CLOSED));
    await vi.waitFor(() => expect(fx.closes()).toBe(1));
    expect(client.messages).toEqual(expected);
  };

  it.each(["authority revoked", "native connection replaced"])("never sends a queued alias notice after %s behind a held write", async change => {
    const registry = heldRegistry(); const deps = wiringDeps(undefined, undefined, registry.make);
    let live = NC; deps.value = { ...deps.value, state: state(() => live) };
    const seen = observed(makeAcpContextWiring(deps.value)); const fx = await fixture({ context: seen.context });
    try {
      const client = await heldBehindPrompt(fx);
      await vi.waitFor(() => expect(registry.register).toHaveBeenCalledOnce());
      registry.release();
      // The wiring handed the notice to the writer, and every pre-queue step has settled.
      await vi.waitFor(() => expect(seen.emits).toHaveLength(1)); await tick();
      if (change === "authority revoked") fx.deny(); else live = "b_fedcba9876543210fedcba9876543210";
      hold!.release();
      await closedWith(fx, client, [created, prompted]);
      expect(hold!.sent.filter(raw => raw.includes("_nexus/context/alias"))).toEqual([]);
    } finally { await fx.close(); }
  });

  it("never forwards a native frame queued behind a held local reply after authority is revoked", async () => {
    const fx = await fixture({ context: makeAcpContextWiring(wiringDeps().value) });
    try {
      const client = await fx.client();
      hold = heldSends(raw => raw.includes('"id":"held"'));
      client.ws.send('{"jsonrpc":"2.0","id":"held","method":"_nexus/context/resolve","params":{"alias":"acp_11111111-1111-4111-8111-111111111111"}}');
      await vi.waitFor(() => expect(hold!.held).toHaveLength(1));
      const update = '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"primary","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"late"}}}}';
      fx.emit(update); await tick();
      fx.deny(); hold.release();
      await closedWith(fx, client, ['{"jsonrpc":"2.0","id":"held","error":{"code":-32003,"message":"ACP context alias unavailable"}}']);
      expect(hold.sent).not.toContain(update);
    } finally { await fx.close(); }
  });

  it.each(["authority revoked", "native connection replaced"])("never sends a queued resolve result after %s behind a held write", async change => {
    const { db, storeInstanceId } = await store(); const deps = wiringDeps(db, storeInstanceId);
    let live = NC; deps.value = { ...deps.value, state: state(() => live) };
    const seen = observed(makeAcpContextWiring(deps.value)); const fx = await fixture({ context: seen.context });
    try {
      const client = await fx.client();
      client.ws.send(newSession); await vi.waitFor(() => expect(fx.sent).toHaveLength(1)); fx.emit(descriptor); fx.emit(created);
      await vi.waitFor(() => expect(client.messages).toHaveLength(2));
      const alias = JSON.parse(client.messages[1]!).params.alias as string;
      hold = heldSends(raw => raw === prompted);
      client.ws.send(prompt); await vi.waitFor(() => expect(fx.sent).toHaveLength(2)); fx.emit(prompted);
      await vi.waitFor(() => expect(hold!.held).toHaveLength(1));
      client.ws.send(`{"jsonrpc":"2.0","id":"r","method":"_nexus/context/resolve","params":{"alias":"${alias}"}}`);
      // The repository resolved it and the result was handed to the writer.
      await vi.waitFor(() => expect(seen.emits).toHaveLength(2)); await tick();
      expect(seen.emits[1]).toContain('"result"');
      if (change === "authority revoked") fx.deny(); else live = "b_fedcba9876543210fedcba9876543210";
      hold.release();
      await closedWith(fx, client, [created, client.messages[1]!, prompted]);
      expect(hold.sent.filter(raw => raw.includes('"id":"r"'))).toEqual([]);
    } finally { await fx.close(); }
  });
});

describe("ingress retention for a locally handled resolve", () => {
  /** A repository whose resolve waits on a re-armable gate and then refuses. */
  function heldResolver() {
    let gate = Promise.resolve(); let open = () => {};
    const resolve = vi.fn(async () => { await gate; throw new Error("unknown alias"); });
    const make = (() => Object.freeze({ register: vi.fn(), resolve })) as unknown as typeof makeAcpSessionRegistry;
    return { resolve, make, hold: () => { gate = new Promise<void>(release => { open = release; }); }, release: () => open() };
  }
  const MiB = 1024 * 1024;
  /** A valid small lookup, whitespace-padded to exactly `bytes`. */
  const padded = (id: string, bytes: number) => {
    const head = `{"jsonrpc":"2.0","id":"${id}","method":"_nexus/context/resolve","params":{"alias":"acp_11111111-1111-4111-8111-111111111111"}`;
    return head + " ".repeat(bytes - head.length - 1) + "}";
  };
  const prompt3 = `{"jsonrpc":"2.0","id":3,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"${"x".repeat(3 * MiB)}"}]}}`;
  const refusal = (id: string) => `{"jsonrpc":"2.0","id":"${id}","error":{"code":-32003,"message":"ACP context alias unavailable"}}`;

  it("keeps the whole padded frame charged while its repository lookup is pending", async () => {
    const held = heldResolver(); held.hold();
    const fx = await fixture({ context: makeAcpContextWiring(wiringDeps(undefined, undefined, held.make).value) });
    try {
      const { ws, messages } = await fx.client();
      // Two 15 MiB lookups whose pending work still holds each raw frame.
      ws.send(padded("a", 15 * MiB)); ws.send(padded("b", 15 * MiB));
      await vi.waitFor(() => expect(held.resolve).toHaveBeenCalledTimes(2));
      // 30 MiB still charged plus this 3 MiB frame exceeds the 32 MiB ingress bound.
      ws.send(prompt3);
      await vi.waitFor(() => expect(ws.readyState === WebSocket.CLOSED || fx.sent.length > 0).toBe(true));
      expect(fx.sent).toEqual([]);
      await vi.waitFor(() => expect(ws.readyState).toBe(WebSocket.CLOSED)); expect(messages).toEqual([]);
    } finally { held.release(); await fx.close(); }
  });

  it("releases a settled lookup's bytes exactly once", async () => {
    const held = heldResolver(); held.hold();
    const fx = await fixture({ context: makeAcpContextWiring(wiringDeps(undefined, undefined, held.make).value) });
    try {
      const { ws, messages } = await fx.client();
      ws.send(padded("a", 15 * MiB)); ws.send(padded("b", 15 * MiB));
      await vi.waitFor(() => expect(held.resolve).toHaveBeenCalledTimes(2));
      held.release(); await vi.waitFor(() => expect(messages).toEqual([refusal("a"), refusal("b")]));
      // Released: another 30 MiB of held lookups is admitted. Released only once: 3 MiB more
      // still overflows, so the channel closes without forwarding it.
      held.hold(); ws.send(padded("c", 15 * MiB)); ws.send(padded("d", 15 * MiB));
      await vi.waitFor(() => expect(held.resolve).toHaveBeenCalledTimes(4));
      ws.send(prompt3);
      await vi.waitFor(() => expect(ws.readyState === WebSocket.CLOSED || fx.sent.length > 0).toBe(true));
      expect(fx.sent).toEqual([]);
      await vi.waitFor(() => expect(ws.readyState).toBe(WebSocket.CLOSED));
    } finally { held.release(); await fx.close(); }
  });
});

describe("Gateway-owned _nexus/context/ methods on backend egress", () => {
  const lookalike = (method: string) => `{"jsonrpc":"2.0","method":"${method}","params":{"sessionId":"context-1","alias":"acp_22222222-2222-4222-8222-222222222222"}}`;
  const lookalikes = [
    lookalike("_nexus/context/alias"),
    // Escaped spellings decode to the same method; the fence compares the decoded value.
    lookalike("\\u005fnexus/context/alias"), lookalike("_nexus\\/context\\/alias"), lookalike("_nexus/cont\\u0065xt/alias"),
    // A native request lookalike and a notification lookalike of the local lookup.
    '{"jsonrpc":"2.0","id":"native-1","method":"_nexus/context/resolve","params":{"alias":"acp_22222222-2222-4222-8222-222222222222"}}',
    '{"jsonrpc":"2.0","method":"_nexus/context/resolve","params":{"alias":"acp_22222222-2222-4222-8222-222222222222"}}',
    lookalike("_nexus/context/anything"),
  ];
  // Not reserved: an unknown extension and a near miss of the prefix pass through unchanged.
  const extension = '{"jsonrpc":"2.0","method":"_vendor/notice","params":{"sessionId":"primary","n":1e30}}';
  const nearMiss = '{"jsonrpc":"2.0","method":"_nexus/contextual","params":{}}';

  it("drops every backend lookalike, keeps the channel, and still discloses the genuine notice exactly once", async () => {
    const { db, storeInstanceId } = await store(); const deps = wiringDeps(db, storeInstanceId);
    const fx = await fixture({ context: makeAcpContextWiring(deps.value) });
    try {
      const { ws, messages } = await fx.client();
      for (const raw of lookalikes) fx.emit(raw);
      fx.emit(extension); fx.emit(nearMiss);
      await vi.waitFor(() => expect(messages).toEqual([extension, nearMiss]));
      ws.send(newSession); await vi.waitFor(() => expect(fx.sent).toEqual([newSession])); fx.emit(descriptor); fx.emit(created);
      await vi.waitFor(() => expect(messages).toHaveLength(4));
      // Lookalikes again, now naming a live context, then a barrier that is forwarded.
      for (const raw of lookalikes) fx.emit(raw);
      fx.emit(extension); await vi.waitFor(() => expect(messages).toHaveLength(5));
      expect(messages.slice(0, 3)).toEqual([extension, nearMiss, created]);
      const genuine = JSON.parse(messages[3]!);
      expect(genuine).toEqual({ jsonrpc: "2.0", method: "_nexus/context/alias", params: { sessionId: "context-1", alias: expect.stringMatching(/^acp_/) } });
      expect(genuine.params.alias).toBe((await db.execute("SELECT alias FROM gateway_acp_context_aliases")).rows[0]!.alias);
      expect(messages[4]).toBe(extension);
      expect(deps.logs).toEqual(Array(2 * lookalikes.length).fill("acp_context_backend_reserved"));
      expect(ws.readyState).toBe(WebSocket.OPEN); expect(fx.closes()).toBe(0); expect(fx.sent).toEqual([newSession]);
    } finally { await fx.close(); }
  });

  it("forwards the same backend frames unchanged with the flag off", async () => {
    const fx = await fixture({ seam: false });
    try {
      const { messages } = await fx.client();
      for (const raw of [...lookalikes, extension, nearMiss]) fx.emit(raw);
      await vi.waitFor(() => expect(messages).toEqual([...lookalikes, extension, nearMiss]));
    } finally { await fx.close(); }
  });
});

describe("MAX_FRAME bound on every frame the single egress writer sends", () => {
  const MAX_FRAME = 16 * 1024 * 1024;
  const HEAD = '{"jsonrpc":"2.0","id":';
  type Fixture = Awaited<ReturnType<typeof fixture>>;
  type Peer = { ws: WebSocket; messages: string[] };
  let spy: ReturnType<typeof heldSends> | undefined;
  afterEach(() => { spy?.restore(); spy = undefined; });
  /** Records every frame the server hands to ws.send; holds none. */
  const record = () => (spy = heldSends(() => false));
  const sizes = (frames: readonly string[]) => frames.map(raw => Buffer.byteLength(raw));
  /** Everything the Gateway actually sent is within MAX_FRAME and passes the real parser. */
  const conforming = (frames: readonly string[]) => {
    for (const raw of frames) { expect(Buffer.byteLength(raw)).toBeLessThanOrEqual(MAX_FRAME); expect(() => parseAcpWire(raw)).not.toThrow(); }
  };
  const lookup = (idJson: string, alias: string) => `${HEAD}${idJson},"method":"_nexus/context/resolve","params":{"alias":"${alias}"}}`;
  /** A lookup without params: always the uniform refusal, decided before any repository call. */
  const bare = (idJson: string) => `${HEAD}${idJson},"method":"_nexus/context/resolve"}`;
  const refusal = (idJson: string) => `${HEAD}${idJson},"error":{"code":-32003,"message":"ACP context alias unavailable"}}`;
  /** A valid id lexeme of the given kind for which `frame(id)` is exactly `bytes` long. */
  const sized = (kind: "string" | "number", frame: (idJson: string) => string, bytes: number) => kind === "string"
    ? `"${"x".repeat(bytes - Buffer.byteLength(frame('""')))}"`
    // `1.000…0` is the integer 1 to parseAcpWire, and its lexeme is echoed unchanged.
    : `1.${"0".repeat(bytes - Buffer.byteLength(frame("1.")))}`;
  /** The refused frame is never sent: nothing beyond `before` reaches the client and the channel closes. */
  async function closedWithout(fx: Fixture, client: Peer, before: readonly string[]) {
    await vi.waitFor(() => expect(client.ws.readyState === WebSocket.CLOSED || client.messages.length > before.length).toBe(true), { timeout: 10_000 });
    expect(sizes(client.messages)).toEqual(sizes(before));
    await vi.waitFor(() => expect(client.ws.readyState).toBe(WebSocket.CLOSED));
    await vi.waitFor(() => expect(fx.closes()).toBe(1));
    expect(sizes(client.messages)).toEqual(sizes(before));
    expect(client.messages.every((raw, index) => raw === before[index])).toBe(true);
  }
  async function flagOn() {
    const { db, storeInstanceId } = await store();
    return { db, fx: await fixture({ context: makeAcpContextWiring(wiringDeps(db, storeInstanceId).value) }) };
  }
  /** An own alias on a live channel; `result(id)` is the exact local reply for any id lexeme. */
  async function ownAlias(fx: Fixture) {
    const client = await fx.client();
    client.ws.send(newSession); await vi.waitFor(() => expect(fx.sent).toEqual([newSession])); fx.emit(descriptor); fx.emit(created);
    await vi.waitFor(() => expect(client.messages).toHaveLength(2));
    const alias = JSON.parse(client.messages[1]!).params.alias as string;
    // Everything after the id lexeme is id-independent: the stored row's metadata and createdAt.
    client.ws.send(lookup('"probe"', alias)); await vi.waitFor(() => expect(client.messages).toHaveLength(3));
    const probe = client.messages[2]!; expect(probe.startsWith(`${HEAD}"probe","result":{"alias":"${alias}",`)).toBe(true);
    const tail = probe.slice(`${HEAD}"probe"`.length);
    return { client, alias, result: (idJson: string) => `${HEAD}${idJson}${tail}` };
  }

  it("never sends the oversized result of an exactly 16 MiB local resolve with a long string id; the channel closes cleanly", async () => {
    record(); const { db, fx } = await flagOn();
    try {
      const own = await ownAlias(fx);
      // A forwarded request still outstanding when the channel closes.
      own.client.ws.send(prompt); await vi.waitFor(() => expect(fx.sent).toEqual([newSession, prompt]));
      const id = sized("string", idJson => lookup(idJson, own.alias), MAX_FRAME); const request = lookup(id, own.alias);
      expect(Buffer.byteLength(request)).toBe(MAX_FRAME);
      const admitted = parseAcpWire(request);
      expect([admitted.kind, admitted.method, admitted.idJson === id]).toEqual(["request", "_nexus/context/resolve", true]);
      // The result echoes the 16 MiB id lexeme plus metadata: over the frame bound.
      expect(Buffer.byteLength(own.result(id))).toBeGreaterThan(MAX_FRAME);
      const before = [...own.client.messages];
      own.client.ws.send(request);
      await closedWithout(fx, own.client, before);
      // No result, no synthetic error, no rewrite or truncation: nothing at all for that id.
      expect(sizes(spy!.sent.filter(raw => raw.startsWith(`${HEAD}"xxxxxxxx`)))).toEqual([]);
      conforming(spy!.sent);
      // Both the pending local lookup and the outstanding forwarded prompt went down with one
      // close: the backend was closed exactly once and nothing was forwarded to Core.
      await settle();
      expect(sizes(own.client.messages)).toEqual(sizes(before)); expect(fx.sent).toEqual([newSession, prompt]); expect(fx.closes()).toBe(1);
      // The transport and the store are intact: a fresh channel resolves the same row normally.
      const fresh = await fx.client(); fresh.ws.send(lookup('"after"', own.alias));
      await vi.waitFor(() => expect(fresh.messages).toHaveLength(1));
      expect(fresh.messages[0]).toBe(own.result('"after"'));
      expect(Number((await db.execute("SELECT COUNT(*) AS n FROM gateway_acp_context_aliases")).rows[0]!.n)).toBe(1);
    } finally { await fx.close(); }
  }, 30_000);

  it.each([["string", 0], ["string", 1], ["number", 0], ["number", 1]] as const)(
    "a local resolve result for a %s id at MAX_FRAME + %i bytes is sent unchanged only within the bound", async (kind, over) => {
      record(); const { fx } = await flagOn();
      try {
        const own = await ownAlias(fx);
        const id = sized(kind, own.result, MAX_FRAME + over); const reply = own.result(id);
        expect(Buffer.byteLength(reply)).toBe(MAX_FRAME + over);
        const request = lookup(id, own.alias);
        expect(Buffer.byteLength(request)).toBeLessThanOrEqual(MAX_FRAME); expect(parseAcpWire(request).idJson === id).toBe(true);
        const before = [...own.client.messages]; own.client.ws.send(request);
        if (over === 0) {
          await vi.waitFor(() => expect(own.client.messages).toHaveLength(before.length + 1), { timeout: 10_000 });
          // Byte for byte, including the whole id lexeme.
          expect(sizes([own.client.messages.at(-1)!])).toEqual([MAX_FRAME]); expect(own.client.messages.at(-1) === reply).toBe(true);
          expect(own.client.ws.readyState).toBe(WebSocket.OPEN); expect(fx.closes()).toBe(0);
        } else await closedWithout(fx, own.client, before);
        conforming(spy!.sent); expect(fx.sent).toEqual([newSession]);
      } finally { await fx.close(); }
    }, 30_000);

  it.each([["string", 0], ["string", 1], ["number", 0], ["number", 1]] as const)(
    "a local refusal for a %s id at MAX_FRAME + %i bytes is sent unchanged only within the bound", async (kind, over) => {
      record(); const fx = await fixture({ context: makeAcpContextWiring(wiringDeps().value) });
      try {
        const client = await fx.client();
        const id = sized(kind, refusal, MAX_FRAME + over); const request = bare(id);
        expect(Buffer.byteLength(request)).toBeLessThanOrEqual(MAX_FRAME); expect(parseAcpWire(request).kind).toBe("request");
        client.ws.send(request);
        if (over === 0) {
          await vi.waitFor(() => expect(client.messages).toHaveLength(1), { timeout: 10_000 });
          expect(sizes(client.messages)).toEqual([MAX_FRAME]); expect(client.messages[0] === refusal(id)).toBe(true);
          expect(client.ws.readyState).toBe(WebSocket.OPEN); expect(fx.closes()).toBe(0);
        } else await closedWithout(fx, client, []);
        conforming(spy!.sent); expect(fx.sent).toEqual([]);
      } finally { await fx.close(); }
    }, 30_000);

  it("echoes unusual valid id lexemes byte for byte in local results and refusals", async () => {
    const { fx } = await flagOn();
    try {
      const own = await ownAlias(fx);
      const ids = ['"\\u0041\\/\\"\\\\é😀"', '""', "null", "-0", "0", "1e2", "-9223372036854775808", "9223372036854775807",
        `1.${"0".repeat(1024 * 1024)}`, `"${"y".repeat(4 * 1024 * 1024)}"`];
      for (const id of ids) {
        const at = own.client.messages.length;
        own.client.ws.send(lookup(id, own.alias)); await vi.waitFor(() => expect(own.client.messages).toHaveLength(at + 1));
        expect(own.client.messages[at] === own.result(id)).toBe(true);
        own.client.ws.send(bare(id)); await vi.waitFor(() => expect(own.client.messages).toHaveLength(at + 2));
        expect(own.client.messages[at + 1] === refusal(id)).toBe(true);
      }
      expect(own.client.ws.readyState).toBe(WebSocket.OPEN); expect(fx.sent).toEqual([newSession]);
    } finally { await fx.close(); }
  }, 30_000);

  it.each([0, 1])("an alias notice at MAX_FRAME + %i bytes is sent unchanged only within the bound", async over => {
    const notice = (alias: string) => JSON.stringify({ jsonrpc: "2.0", method: "_nexus/context/alias", params: { sessionId: "context-1", alias } });
    const alias = "z".repeat(MAX_FRAME + over - Buffer.byteLength(notice("")));
    const register = vi.fn(async () => alias);
    const make = (() => Object.freeze({ register, resolve: vi.fn() })) as unknown as typeof makeAcpSessionRegistry;
    record(); const fx = await fixture({ context: makeAcpContextWiring(wiringDeps(undefined, undefined, make).value) });
    try {
      const client = await fx.client();
      client.ws.send(newSession); await vi.waitFor(() => expect(fx.sent).toEqual([newSession])); fx.emit(descriptor); fx.emit(created);
      // The response is forwarded first; the immediate registration's notice follows it.
      await vi.waitFor(() => expect(register).toHaveBeenCalledOnce());
      await vi.waitFor(() => expect(client.messages.length).toBeGreaterThan(0)); expect(client.messages[0]).toBe(created);
      if (over === 0) {
        await vi.waitFor(() => expect(client.messages).toHaveLength(2), { timeout: 10_000 });
        expect(sizes(client.messages)).toEqual([Buffer.byteLength(created), MAX_FRAME]); expect(client.messages[1] === notice(alias)).toBe(true);
        expect(client.ws.readyState).toBe(WebSocket.OPEN); expect(fx.closes()).toBe(0);
      } else await closedWithout(fx, client, [created]);
      conforming(spy!.sent);
    } finally { await fx.close(); }
  }, 30_000);

  it.each([["on", true], ["off", false]] as const)("forwards a native frame of exactly MAX_FRAME unchanged and never one byte more, flag %s", async (_flag, on) => {
    const update = (bytes: number) => {
      const head = '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"primary","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"';
      const end = '"}}}}';
      return head + "w".repeat(bytes - head.length - end.length) + end;
    };
    record(); const fx = await fixture(on ? { context: makeAcpContextWiring(wiringDeps().value) } : { seam: false });
    try {
      const client = await fx.client(); const exact = update(MAX_FRAME);
      fx.emit(exact); await vi.waitFor(() => expect(client.messages).toHaveLength(1), { timeout: 10_000 });
      expect(sizes(client.messages)).toEqual([MAX_FRAME]); expect(client.messages[0] === exact).toBe(true);
      expect(client.ws.readyState).toBe(WebSocket.OPEN);
      fx.emit(update(MAX_FRAME + 1)); await closedWithout(fx, client, [exact]);
      conforming(spy!.sent);
    } finally { await fx.close(); }
  }, 30_000);
});

describe("flag-off ACP channel is unchanged", () => {
  it("forwards _nexus/context/resolve exactly as any unknown method and needs no seam", async () => {
    const fx = await fixture({ seam: false });
    try {
      const { ws, messages } = await fx.client();
      const resolve = '{"jsonrpc":"2.0","id":1,"method":"_nexus/context/resolve","params":{"alias":"acp_x"}}';
      const unknown = '{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"Method not found"}}';
      ws.send(resolve); await vi.waitFor(() => expect(fx.sent).toEqual([resolve]));
      fx.emit(unknown); await vi.waitFor(() => expect(messages).toEqual([unknown]));
      expect(fx.operations).toEqual(["connect", "connect", "connect", "read"]);
    } finally { await fx.close(); }
  });
});

describe("default daemon open negotiation", () => {
  const frame = (raw: string) => { const body = Buffer.from(raw); const header = Buffer.alloc(4); header.writeUInt32BE(body.length); return Buffer.concat([header, body]); };
  const ack = (requestId: string, seam: boolean) => JSON.stringify({ version: 1, requestId, result: {
    version: 1, protocolVersion: 1, target: { ...binding, conversationId: null }, access: "control", backend: "native-acp", framing: "u32be-jsonrpc",
    sendMethods: [], limitations: [], profile: { protocolVersion: 1, liveBufferCapacity: 64 },
    limits: { maxFrameBytes: 16777216, queuedFramesPerDirection: 16, maxIngressQueuedBytes: 33554432, maxEgressQueuedBytes: 33554432 },
    ...(seam ? { descriptorSeam: 1, nativeConnection: NC, backendId: "claude" } : {}) } });
  async function daemon(reply: (request: DaemonIpcRequest) => string) {
    const home = await mkdtempAsync(join(tmpdir(), "acp-ctx-daemon-")); const requests: DaemonIpcRequest[] = []; const sockets = new Set<net.Socket>();
    const path = join(home, "ipc");
    const server = net.createServer(socket => {
      sockets.add(socket); socket.on("error", () => {}); socket.once("close", () => sockets.delete(socket)); let bytes = Buffer.alloc(0); let first = true;
      socket.on("data", chunk => {
        bytes = Buffer.concat([bytes, chunk]);
        while (first && bytes.length >= 4 && bytes.length >= 4 + bytes.readUInt32BE(0)) {
          const size = bytes.readUInt32BE(0); const request = JSON.parse(bytes.subarray(4, 4 + size).toString()) as DaemonIpcRequest;
          bytes = bytes.subarray(4 + size); first = false; requests.push(request); socket.write(frame(reply(request)));
        }
      });
    });
    await new Promise<void>(resolve => server.listen(path, resolve));
    await writeFileAsync(join(home, "daemon-ipc-endpoint.json"), JSON.stringify({ version: 1, path, token: "fixture-token", daemonBootId: "boot", createdAt: 0 }));
    return { home, requests, close: async () => { for (const s of sockets) s.destroy(); await new Promise<void>(r => server.close(() => r())); await rmAsync(home, { recursive: true, force: true }); } };
  }
  const params = (request: DaemonIpcRequest) => (request.call as { params: Record<string, unknown> }).params;

  it("requests the seam only on flag-on ordinary channels, never on initial launch or with the flag off", async () => {
    const core = await daemon(request => ack(request.requestId, params(request).acceptsContextDescriptor === true));
    const on = await fixture({ context: makeAcpContextWiring(wiringDeps().value), nexusHome: core.home });
    const off = await fixture({ nexusHome: core.home });
    try {
      (await on.client()).ws.close(); (await on.client("&intent=initial-launch-authentication")).ws.close(); (await off.client()).ws.close();
      expect(core.requests.map(params)).toEqual([
        { protocolVersion: 1, ...binding, access: "control", acceptsContextDescriptor: true },
        { protocolVersion: 1, ...binding, access: "control", intent: "initial-launch-authentication" },
        { protocolVersion: 1, ...binding, access: "control" },
      ]);
    } finally { await on.close(); await off.close(); await core.close(); }
  });

  it.each(["old Core refusal", "legacy ACK"])("fails a flag-on upgrade on %s with exactly one open and no retry", async mode => {
    const core = await daemon(request => mode === "legacy ACK" ? ack(request.requestId, false)
      : JSON.stringify({ version: 1, requestId: request.requestId, error: { code: -32602, message: "invalid ACP channel open parameters" } }));
    const fx = await fixture({ context: makeAcpContextWiring(wiringDeps().value), nexusHome: core.home });
    try {
      await expect(fx.client()).rejects.toThrow(); await settle();
      expect(core.requests).toHaveLength(1); expect(params(core.requests[0]!).acceptsContextDescriptor).toBe(true);
    } finally { await fx.close(); await core.close(); }
  });
});
