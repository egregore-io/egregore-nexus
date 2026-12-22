// @vitest-environment node
import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { fileURLToPath } from "node:url";

import { afterEach, describe, expect, it } from "vitest";
import { WebSocketServer, type WebSocket } from "ws";

const SCRIPT = fileURLToPath(new URL("../../../scripts/im-adapters/slack.mjs", import.meta.url));
const BOT_TOKEN = "xoxb-111-222-secretbot";
const APP_TOKEN = "xapp-1-A111-333-secretapp";
const MAX_FRAME_BYTES = 64 * 1024;

type Frame = Record<string, any>;
type Reply = { status?: number; headers?: Record<string, string>; body: unknown; destroy?: boolean };
type Handler = (params: Record<string, string>, call: number) => Reply | Record<string, unknown>;
interface Call { method: string; params: Record<string, string>; auth: string | undefined }

class MockSlack {
  calls: Call[] = [];
  acks: string[] = [];
  sockets: WebSocket[] = [];
  connections = 0;
  autoHello = true;
  /** Team the events_api envelopes claim (the auth.test default is T1). */
  team = "T1";
  private handlers = new Map<string, Handler>();
  private posts = 0;
  private http!: Server;
  private wss!: WebSocketServer;
  apiBaseUrl = "";
  wsUrl = "";

  async start(): Promise<void> {
    this.wss = new WebSocketServer({ port: 0, host: "127.0.0.1" });
    await new Promise<void>((resolve) => this.wss.once("listening", () => resolve()));
    this.wsUrl = `ws://127.0.0.1:${(this.wss.address() as AddressInfo).port}/`;
    this.wss.on("connection", (socket) => {
      this.connections += 1;
      this.sockets.push(socket);
      socket.on("message", (data) => {
        const parsed = JSON.parse(String(data)) as { envelope_id?: string };
        if (parsed.envelope_id) this.acks.push(parsed.envelope_id);
      });
      if (this.autoHello) socket.send(JSON.stringify({ type: "hello", num_connections: 1 }));
    });
    this.http = createServer((req, res) => void this.serve(req, res));
    await new Promise<void>((resolve) => this.http.listen(0, "127.0.0.1", () => resolve()));
    this.apiBaseUrl = `http://127.0.0.1:${(this.http.address() as AddressInfo).port}/api`;
  }

  on(method: string, handler: Handler): void { this.handlers.set(method, handler); }
  count(method: string): number { return this.calls.filter((call) => call.method === method).length; }
  callsOf(method: string): Call[] { return this.calls.filter((call) => call.method === method); }

  emit(envelope: Record<string, unknown>): void {
    const socket = this.sockets.at(-1);
    if (!socket) throw new Error("no socket connected");
    socket.send(JSON.stringify(envelope));
  }

  event(event: Record<string, unknown>, envelopeId = `env-${Math.random()}`): void {
    this.emit({ envelope_id: envelopeId, type: "events_api", payload: { type: "event_callback", team_id: this.team, event } });
  }

  async stop(): Promise<void> {
    for (const socket of this.sockets) socket.terminate();
    await new Promise<void>((resolve) => this.wss.close(() => resolve()));
    this.http.closeAllConnections();
    await new Promise<void>((resolve) => this.http.close(() => resolve()));
  }

  private async serve(req: IncomingMessage, res: ServerResponse): Promise<void> {
    let raw = "";
    for await (const chunk of req) raw += String(chunk);
    const method = (req.url ?? "").replace(/^\/api\//, "").split("?")[0] ?? "";
    const params = Object.fromEntries(new URLSearchParams(raw));
    this.calls.push({ method, params, auth: req.headers.authorization });
    const call = this.count(method);
    const handler = this.handlers.get(method);
    const result = handler ? handler(params, call) : this.defaults(method, params);
    const reply: Reply = "body" in result ? (result as Reply) : { body: result };
    if (reply.destroy) {
      // The request was applied, then the connection died before any response.
      req.socket.destroy();
      return;
    }
    res.writeHead(reply.status ?? 200, { "content-type": "application/json", ...reply.headers });
    res.end(JSON.stringify(reply.body));
  }

  private defaults(method: string, params: Record<string, string>): Record<string, unknown> {
    switch (method) {
      case "auth.test": return { ok: true, user_id: "UBOT", user: "nexus", bot_id: "BBOT", team_id: "T1" };
      case "apps.connections.open": return { ok: true, url: this.wsUrl };
      case "users.info":
        return { ok: true, user: { id: params.user, name: "operator.u", profile: { display_name: "", real_name: "Operator User" } } };
      case "chat.postMessage":
        this.posts += 1;
        return { ok: true, channel: params.channel, ts: `1700000000.00010${this.posts}` };
      case "conversations.join": return { ok: true, channel: { id: params.channel } };
      case "conversations.create": return { ok: true, channel: { id: "CNEW", name: params.name } };
      default: return { ok: false, error: "unknown_method" };
    }
  }
}

class Adapter {
  frames: Frame[] = [];
  transcript = "";
  exitCode: number | null | undefined;
  readonly exited: Promise<number | null>;
  private buffer = "";
  private waiters: Array<() => void> = [];

  constructor(readonly child: ChildProcessWithoutNullStreams) {
    child.stdout.setEncoding("utf8");
    child.stdout.on("data", (chunk: string) => {
      this.transcript += chunk;
      this.buffer += chunk;
      let newline = this.buffer.indexOf("\n");
      while (newline >= 0) {
        const line = this.buffer.slice(0, newline);
        this.buffer = this.buffer.slice(newline + 1);
        expect(Buffer.byteLength(line, "utf8")).toBeLessThan(MAX_FRAME_BYTES);
        this.frames.push(JSON.parse(line) as Frame);
        newline = this.buffer.indexOf("\n");
      }
      for (const wake of this.waiters.splice(0)) wake();
    });
    child.stderr.setEncoding("utf8");
    child.stderr.on("data", (chunk: string) => { this.transcript += chunk; });
    this.exited = new Promise((resolve) => child.once("exit", (code) => {
      this.exitCode = code;
      resolve(code);
    }));
  }

  send(frame: Frame): void { this.child.stdin.write(`${JSON.stringify(frame)}\n`); }

  of(t: string): Frame[] { return this.frames.filter((frame) => frame.t === t); }

  async waitFor(predicate: (frame: Frame) => boolean, timeoutMs = 4_000): Promise<Frame> {
    const deadline = Date.now() + timeoutMs;
    while (true) {
      const found = this.frames.find(predicate);
      if (found) return found;
      const remaining = deadline - Date.now();
      if (remaining <= 0) throw new Error(`timed out; frames: ${JSON.stringify(this.frames.map((frame) => frame.t + ":" + (frame.state ?? frame.reason ?? "")))}`);
      await new Promise<void>((resolve) => {
        const timer = setTimeout(resolve, remaining);
        this.waiters.push(() => { clearTimeout(timer); resolve(); });
      });
    }
  }
}

const adapters: Adapter[] = [];
const mocks: MockSlack[] = [];

afterEach(async () => {
  for (const adapter of adapters.splice(0)) {
    if (adapter.exitCode === undefined) adapter.child.kill("SIGKILL");
    await adapter.exited;
    // No token may ever cross stdout or stderr, whatever happened in the test.
    expect(adapter.transcript).not.toContain(BOT_TOKEN);
    expect(adapter.transcript).not.toContain(APP_TOKEN);
    expect(adapter.transcript).not.toMatch(/xox[a-z]?-|xapp-/);
  }
  await Promise.all(mocks.splice(0).map((mock) => mock.stop()));
});

async function mockSlack(): Promise<MockSlack> {
  const mock = new MockSlack();
  await mock.start();
  mocks.push(mock);
  return mock;
}

function launch(): Adapter {
  const child = spawn(process.execPath, [SCRIPT], {
    env: { PATH: process.env.PATH ?? "/usr/bin:/bin", HOME: process.env.HOME ?? "/tmp", LANG: "C.UTF-8" },
    stdio: ["pipe", "pipe", "pipe"],
  });
  const adapter = new Adapter(child);
  adapters.push(adapter);
  return adapter;
}

function init(adapter: Adapter, mock: MockSlack | undefined, overrides: Frame = {}): void {
  adapter.send({
    t: "transport/init",
    protocolVersions: [1, 2],
    generation: 1,
    config: { apiBaseUrl: mock?.apiBaseUrl ?? "http://127.0.0.1:9/api", ...(overrides.config ?? {}) },
    account: { accountId: "acct-1", provider: "slack", workspace: "T1", mode: "relay" },
    credentials: { botToken: BOT_TOKEN, appToken: APP_TOKEN },
    since: 0,
    ...overrides,
    ...(overrides.config ? { config: { apiBaseUrl: mock?.apiBaseUrl, ...overrides.config } } : {}),
  });
}

async function ready(overrides: Frame = {}): Promise<{ adapter: Adapter; mock: MockSlack }> {
  const mock = await mockSlack();
  const adapter = launch();
  await adapter.waitFor((frame) => frame.t === "transport/hello");
  init(adapter, mock, overrides);
  await adapter.waitFor((frame) => frame.t === "transport/health" && frame.state === "ready");
  return { adapter, mock };
}

const delay = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

describe("slack IM adapter (protocol v2)", { timeout: 15_000 }, () => {
  it("says hello first, then reports connecting and ready with self", async () => {
    const { adapter, mock } = await ready();
    expect(adapter.frames[0]).toEqual({ t: "transport/hello", protocolVersion: 2 });
    const health = adapter.of("transport/health");
    expect(health[0]).toEqual({ t: "transport/health", state: "connecting" });
    expect(health.at(-1)).toEqual({ t: "transport/health", state: "ready", self: { userId: "UBOT", displayName: "nexus", workspace: "T1" } });
    expect(mock.callsOf("auth.test")[0]!.auth).toBe(`Bearer ${BOT_TOKEN}`);
    expect(mock.callsOf("apps.connections.open")[0]!.auth).toBe(`Bearer ${APP_TOKEN}`);
  });

  it("reports missing credentials as needs_auth and stays alive", async () => {
    const mock = await mockSlack();
    const adapter = launch();
    await adapter.waitFor((frame) => frame.t === "transport/hello");
    init(adapter, mock, { credentials: { botToken: BOT_TOKEN } });
    await adapter.waitFor((frame) => frame.t === "transport/health");
    await delay(300);
    expect(adapter.of("transport/health")).toEqual([
      { t: "transport/health", state: "needs_auth", reason: "missing_credentials" },
    ]);
    expect(adapter.exitCode).toBeUndefined();
    expect(mock.calls).toEqual([]);
    adapter.send({ t: "transport/shutdown" });
    expect(await adapter.exited).toBe(0);
  });

  it("stops on invalid_auth without a reconnect storm", async () => {
    const mock = await mockSlack();
    mock.on("auth.test", () => ({ ok: false, error: "invalid_auth" }));
    const adapter = launch();
    init(adapter, mock);
    await adapter.waitFor((frame) => frame.t === "transport/health" && frame.state === "needs_auth");
    await delay(1_500);
    expect(adapter.of("transport/health").at(-1)).toEqual({ t: "transport/health", state: "needs_auth", reason: "invalid_auth" });
    expect(mock.count("auth.test")).toBe(1);
    expect(mock.count("apps.connections.open")).toBe(0);
    expect(adapter.exitCode).toBeUndefined();
  });

  it("maps missing_scope on connect to needs_auth missing_scope:<needed>", async () => {
    const mock = await mockSlack();
    mock.on("apps.connections.open", () => ({ ok: false, error: "missing_scope", needed: "connections:write" }));
    const adapter = launch();
    init(adapter, mock);
    const health = await adapter.waitFor((frame) => frame.t === "transport/health" && frame.state === "needs_auth");
    expect(health.reason).toBe("missing_scope:connections:write");
  });

  it("retries transient connect failures as degraded, then becomes ready", async () => {
    const mock = await mockSlack();
    mock.on("apps.connections.open", (_params, call) => call === 1
      ? { status: 503, body: { ok: false } }
      : { ok: true, url: mock.wsUrl });
    const adapter = launch();
    init(adapter, mock);
    await adapter.waitFor((frame) => frame.t === "transport/health" && frame.state === "ready");
    expect(adapter.of("transport/health").map((frame) => [frame.state, frame.reason])).toEqual([
      ["connecting", undefined], ["degraded", "http_503"], ["ready", undefined],
    ]);
    expect(mock.count("apps.connections.open")).toBe(2);
  });

  it("acks envelopes and emits ingress with displayName, roomKind, threadRef and mentionsSelf", async () => {
    const { adapter, mock } = await ready();
    mock.event({
      type: "message", channel: "C1", channel_type: "channel", user: "U1",
      text: "hi <@UBOT> there", ts: "1700000100.000200", thread_ts: "1700000000.000100",
    }, "env-1");
    const ingress = await adapter.waitFor((frame) => frame.t === "transport/ingress");
    expect(mock.acks).toContain("env-1");
    expect(ingress).toEqual({
      t: "transport/ingress",
      ingressId: "C1:1700000100.000200",
      external: { userId: "U1", displayName: "Operator User" },
      chatId: "C1",
      roomKind: "channel",
      text: "hi <@UBOT> there",
      threadRef: "1700000000.000100",
      sentAt: 1700000100000,
      mentionsSelf: true,
    });
    mock.event({ type: "message", channel: "D9", channel_type: "im", user: "U1", text: "dm", ts: "1700000101.000000", thread_ts: "1700000101.000000" });
    const dm = await adapter.waitFor((frame) => frame.t === "transport/ingress" && frame.chatId === "D9");
    expect(dm.roomKind).toBe("dm");
    expect(dm.threadRef).toBeUndefined();
    expect(dm.mentionsSelf).toBe(false);
    expect(mock.count("users.info")).toBe(1);
  });

  it("omits displayName when users.info fails and truncates huge text under the frame budget", async () => {
    const { adapter, mock } = await ready();
    mock.on("users.info", () => ({ ok: false, error: "user_not_found" }));
    mock.event({ type: "message", channel: "C1", channel_type: "channel", user: "U2", text: "\"x\"".repeat(40_000), ts: "1700000200.000000" });
    const ingress = await adapter.waitFor((frame) => frame.t === "transport/ingress");
    expect(ingress.external).toEqual({ userId: "U2" });
    expect(Buffer.byteLength(JSON.stringify(ingress))).toBeLessThan(60 * 1024);
    expect(ingress.text.length).toBeGreaterThan(1_000);
  });

  it("filters own messages, non-human subtypes and events older than since; dedupes app_mention", async () => {
    const { adapter, mock } = await ready({ since: 1700000000000 });
    const base = { type: "message", channel: "C1", channel_type: "channel", text: "x" };
    mock.event({ ...base, user: "U1", bot_id: "BBOT", ts: "1700000300.000001" });
    mock.event({ ...base, user: "UBOT", ts: "1700000300.000002" });
    for (const [index, subtype] of ["bot_message", "message_changed", "message_deleted", "channel_join", "channel_topic", "group_leave"].entries()) {
      mock.event({ ...base, user: "U1", subtype, ts: `1700000300.00010${index}` });
    }
    mock.event({ ...base, user: "U1", ts: "1699999999.000000" });
    mock.event({ type: "app_mention", channel: "C1", user: "U1", text: "<@UBOT> hey", ts: "1700000301.000000" });
    mock.event({ ...base, user: "U1", text: "<@UBOT> hey", ts: "1700000301.000000" });
    mock.event({ ...base, user: "U1", subtype: "thread_broadcast", ts: "1700000302.000000", thread_ts: "1700000301.000000" });
    mock.event({ ...base, user: "U1", subtype: "file_share", ts: "1700000303.000000" });
    await adapter.waitFor((frame) => frame.t === "transport/ingress" && frame.ingressId === "C1:1700000303.000000");
    await delay(1_800); // past the app_mention hold window
    expect(adapter.of("transport/ingress").map((frame) => frame.ingressId)).toEqual([
      "C1:1700000301.000000",
      "C1:1700000302.000000",
      "C1:1700000303.000000",
    ]);
    expect(adapter.of("transport/ingress")[0]!.mentionsSelf).toBe(true);
    expect(mock.acks.length).toBeGreaterThanOrEqual(12);
  });

  it("emits a lone app_mention after the hold window", async () => {
    const { adapter, mock } = await ready();
    mock.event({ type: "app_mention", channel: "G5", user: "U1", text: "<@UBOT> ping", ts: "1700000400.000000" });
    const ingress = await adapter.waitFor((frame) => frame.t === "transport/ingress");
    expect(ingress).toMatchObject({ ingressId: "G5:1700000400.000000", roomKind: "group", mentionsSelf: true });
  });

  it("delivers as the sender with username/icon, emits receipts and never double-posts", async () => {
    const { adapter, mock } = await ready({ config: { avatars: { alpha: "https://img/alpha.png" }, defaultIcon: ":robot_face:" } });
    adapter.send({
      t: "transport/deliver", obligationId: "ob-1", externalChatId: "C1", lane: { kind: "thread", name: "dev" },
      text: "hello", idempotencyKey: "k-1", as: { name: "alpha" }, threadRef: "1700000000.000100",
    });
    adapter.send({
      t: "transport/deliver", obligationId: "ob-2", externalChatId: "C1", lane: { kind: "thread", name: "dev" },
      text: "second", idempotencyKey: "k-2",
    });
    const first = await adapter.waitFor((frame) => frame.t === "transport/receipt" && frame.obligationId === "ob-1");
    await adapter.waitFor((frame) => frame.t === "transport/receipt" && frame.obligationId === "ob-2");
    expect(first.externalMessageId).toBe("C1:1700000000.000101");
    const [post1, post2] = mock.callsOf("chat.postMessage");
    expect(post1!.auth).toBe(`Bearer ${BOT_TOKEN}`);
    expect(post1!.params).toEqual({ channel: "C1", text: "hello", thread_ts: "1700000000.000100", username: "alpha", icon_url: "https://img/alpha.png" });
    expect(post2!.params).toEqual({ channel: "C1", text: "second", icon_emoji: ":robot_face:" });

    adapter.send({
      t: "transport/deliver", obligationId: "ob-1", externalChatId: "C1", lane: { kind: "thread", name: "dev" },
      text: "hello", idempotencyKey: "k-1", as: { name: "alpha", avatarUrl: "https://img/other.png" },
    });
    await adapter.waitFor((frame) => frame.t === "transport/receipt" && frame.obligationId === "ob-1"
      && adapter.of("transport/receipt").filter((receipt) => receipt.obligationId === "ob-1").length === 2);
    expect(mock.count("chat.postMessage")).toBe(2);
    expect(adapter.of("transport/receipt").filter((receipt) => receipt.obligationId === "ob-1")
      .every((receipt) => receipt.externalMessageId === "C1:1700000000.000101")).toBe(true);
  });

  it("joins and retries on not_in_channel, rejects permanent errors", async () => {
    const { adapter, mock } = await ready();
    mock.on("chat.postMessage", (params, call) => {
      if (params.channel === "CGONE") return { ok: false, error: "channel_not_found" };
      if (call === 1) return { ok: false, error: "not_in_channel" };
      return { ok: true, channel: params.channel, ts: "1700000500.000001" };
    });
    adapter.send({ t: "transport/deliver", obligationId: "ob-j", externalChatId: "C7", lane: { kind: "thread", name: "a" }, text: "t", idempotencyKey: "kj" });
    const receipt = await adapter.waitFor((frame) => frame.t === "transport/receipt");
    expect(receipt).toEqual({ t: "transport/receipt", obligationId: "ob-j", externalMessageId: "C7:1700000500.000001" });
    expect(mock.callsOf("conversations.join").map((call) => call.params.channel)).toEqual(["C7"]);
    expect(mock.count("chat.postMessage")).toBe(2);

    adapter.send({ t: "transport/deliver", obligationId: "ob-x", externalChatId: "CGONE", lane: { kind: "thread", name: "a" }, text: "t", idempotencyKey: "kx" });
    const reject = await adapter.waitFor((frame) => frame.t === "transport/reject");
    expect(reject).toEqual({ t: "transport/reject", obligationId: "ob-x", reason: "channel_not_found" });
  });

  it("waits out a 429 Retry-After and then delivers", async () => {
    const { adapter, mock } = await ready();
    mock.on("chat.postMessage", (params, call) => call === 1
      ? { status: 429, headers: { "retry-after": "1" }, body: { ok: false, error: "ratelimited" } }
      : { ok: true, channel: params.channel, ts: "1700000600.000001" });
    const started = Date.now();
    adapter.send({ t: "transport/deliver", obligationId: "ob-r", externalChatId: "C1", lane: { kind: "thread", name: "a" }, text: "t", idempotencyKey: "kr" });
    await adapter.waitFor((frame) => frame.t === "transport/receipt");
    expect(Date.now() - started).toBeGreaterThanOrEqual(900);
    expect(mock.count("chat.postMessage")).toBe(2);
  });

  it("a post applied before the connection dropped is reported uncertain and never re-posted", async () => {
    const { adapter, mock } = await ready();
    mock.on("chat.postMessage", () => ({ body: {}, destroy: true }));
    adapter.send({ t: "transport/deliver", obligationId: "ob-amb", externalChatId: "C1", lane: { kind: "thread", name: "a" }, text: "t", idempotencyKey: "ob-amb" });
    const outcome = await adapter.waitFor((frame) => frame.t === "transport/uncertain");
    expect(outcome).toMatchObject({ obligationId: "ob-amb", reason: "network_error" });
    await new Promise((resolve) => setTimeout(resolve, 300));
    expect(mock.count("chat.postMessage")).toBe(1);
    expect(adapter.of("transport/receipt")).toHaveLength(0);
    // A 500 may also have been applied: same, one attempt only.
    mock.on("chat.postMessage", () => ({ status: 500, body: { ok: false } }));
    adapter.send({ t: "transport/deliver", obligationId: "ob-500", externalChatId: "C1", lane: { kind: "thread", name: "a" }, text: "t", idempotencyKey: "ob-500" });
    await adapter.waitFor((frame) => frame.t === "transport/uncertain" && frame.obligationId === "ob-500");
    expect(mock.count("chat.postMessage")).toBe(2);
  });

  it("exhausted explicit no-effect rejections hand the obligation back with transport/retry", async () => {
    const { adapter, mock } = await ready();
    mock.on("chat.postMessage", () => ({ status: 503, body: { ok: false } }));
    adapter.send({ t: "transport/deliver", obligationId: "ob-503", externalChatId: "C1", lane: { kind: "thread", name: "a" }, text: "t", idempotencyKey: "ob-503" });
    const retry = await adapter.waitFor((frame) => frame.t === "transport/retry", 20_000);
    expect(retry).toMatchObject({ obligationId: "ob-503", reason: "http_503" });
    expect(retry.retryAfterMs).toBeGreaterThanOrEqual(1_000);
    expect(mock.count("chat.postMessage")).toBe(3);
    // Recovered Slack, same process: the host's re-delivery posts once and gets a receipt.
    mock.on("chat.postMessage", (params) => ({ ok: true, channel: params.channel, ts: "1700000900.000001" }));
    adapter.send({ t: "transport/deliver", obligationId: "ob-503", externalChatId: "C1", lane: { kind: "thread", name: "a" }, text: "t", idempotencyKey: "ob-503" });
    await adapter.waitFor((frame) => frame.t === "transport/receipt" && frame.obligationId === "ob-503");
    expect(mock.count("chat.postMessage")).toBe(4);
  }, 30_000);

  it("refuses credentials for another workspace before opening Socket Mode", async () => {
    const mock = await mockSlack();
    mock.on("auth.test", () => ({ ok: true, user_id: "UBOT", user: "nexus", bot_id: "BBOT", team_id: "T2" }));
    const adapter = launch();
    await adapter.waitFor((frame) => frame.t === "transport/hello");
    init(adapter, mock);
    const health = await adapter.waitFor((frame) => frame.t === "transport/health" && frame.state === "needs_auth");
    expect(health.reason).toBe("workspace_mismatch");
    expect(mock.count("apps.connections.open")).toBe(0);
  });

  it("drops Socket Mode events from another workspace", async () => {
    const { adapter, mock } = await ready();
    mock.team = "T2";
    mock.event({ type: "message", channel: "C1", channel_type: "channel", user: "UOTHER", text: "foreign", ts: "1800000000.000001" });
    mock.team = "T1";
    mock.event({ type: "message", channel: "C1", channel_type: "channel", user: "UOTHER", text: "home", ts: "1800000000.000002" });
    await adapter.waitFor((frame) => frame.t === "transport/ingress");
    await new Promise((resolve) => setTimeout(resolve, 200));
    expect(adapter.of("transport/ingress").map((frame) => frame.text)).toEqual(["home"]);
  });

  it("ensureRoom creates a slugged channel", async () => {
    const { adapter, mock } = await ready({ config: { channelPrefix: "nx-" } });
    adapter.send({ t: "transport/query", id: "q1", op: "ensureRoom", threadName: "  Release Notes: v0.2!! " });
    const result = await adapter.waitFor((frame) => frame.t === "transport/result" && frame.id === "q1");
    expect(result).toEqual({ t: "transport/result", id: "q1", ok: true, roomId: "CNEW" });
    expect(mock.callsOf("conversations.create")[0]!.params).toEqual({ name: "nx-release-notes-v0-2" });
    adapter.send({ t: "transport/query", id: "q2", op: "ensureRoom", threadName: "!!!" });
    await adapter.waitFor((frame) => frame.t === "transport/result" && frame.id === "q2");
    expect(mock.callsOf("conversations.create")[1]!.params.name).toBe("nx-nexus-thread");
  });

  it("ensureRoom falls back to a paginated list and join on name_taken", async () => {
    const { adapter, mock } = await ready();
    mock.on("conversations.create", () => ({ ok: false, error: "name_taken" }));
    mock.on("conversations.list", (params) => params.cursor
      ? { ok: true, channels: [{ id: "CDEV", name: "dev-ops", is_member: false }], response_metadata: { next_cursor: "" } }
      : { ok: true, channels: [{ id: "CGEN", name: "general" }], response_metadata: { next_cursor: "page2" } });
    adapter.send({ t: "transport/query", id: "q3", op: "ensureRoom", threadName: "Dev Ops" });
    const result = await adapter.waitFor((frame) => frame.t === "transport/result" && frame.id === "q3");
    expect(result).toEqual({ t: "transport/result", id: "q3", ok: true, roomId: "CDEV" });
    const lists = mock.callsOf("conversations.list");
    expect(lists).toHaveLength(2);
    expect(lists[0]!.params).toMatchObject({ types: "public_channel", exclude_archived: "true", limit: "200" });
    expect(lists[1]!.params.cursor).toBe("page2");
    expect(mock.callsOf("conversations.join").map((call) => call.params.channel)).toEqual(["CDEV"]);

    mock.on("conversations.list", () => ({ ok: true, channels: [] }));
    adapter.send({ t: "transport/query", id: "q4", op: "ensureRoom", threadName: "missing" });
    const failed = await adapter.waitFor((frame) => frame.t === "transport/result" && frame.id === "q4");
    expect(failed).toEqual({ t: "transport/result", id: "q4", ok: false, error: "name_taken" });
  });

  it("answers rooms and members queries", async () => {
    const { adapter, mock } = await ready();
    mock.on("conversations.list", () => ({ ok: true, channels: [
      { id: "C1", name: "general", is_private: false }, { id: "G1", name: "secret", is_private: true },
    ] }));
    mock.on("conversations.members", () => ({ ok: true, members: ["U1", "U2"] }));
    adapter.send({ t: "transport/query", id: "r", op: "rooms" });
    adapter.send({ t: "transport/query", id: "m", op: "members", room: "C1" });
    expect(await adapter.waitFor((frame) => frame.id === "r")).toEqual({ t: "transport/result", id: "r", ok: true, rows: [
      { roomId: "C1", kind: "channel", name: "general" }, { roomId: "G1", kind: "group", name: "secret" },
    ] });
    expect(await adapter.waitFor((frame) => frame.id === "m")).toEqual({ t: "transport/result", id: "m", ok: true, rows: [{ userId: "U1" }, { userId: "U2" }] });
    expect(mock.callsOf("conversations.list")[0]!.params.types).toBe("public_channel,private_channel");
    expect(mock.callsOf("conversations.members")[0]!.params.channel).toBe("C1");
  });

  it("reconnects with a fresh apps.connections.open on a disconnect envelope", async () => {
    const { adapter, mock } = await ready();
    mock.emit({ type: "disconnect", reason: "refresh_requested", envelope_id: "env-d" });
    await adapter.waitFor((frame) => frame.t === "transport/health" && frame.state === "ready"
      && adapter.of("transport/health").filter((health) => health.state === "ready").length === 2);
    expect(mock.count("apps.connections.open")).toBe(2);
    expect(mock.count("auth.test")).toBe(1);
    expect(mock.connections).toBe(2);
    expect(mock.acks).toContain("env-d");
  });

  it("shuts down with health stopped and exit 0; exits 0 on stdin end", async () => {
    const { adapter } = await ready();
    adapter.send({ t: "transport/shutdown" });
    expect(await adapter.exited).toBe(0);
    expect(adapter.frames.at(-1)).toEqual({ t: "transport/health", state: "stopped" });

    const other = launch();
    await other.waitFor((frame) => frame.t === "transport/hello");
    other.child.stdin.end();
    expect(await other.exited).toBe(0);
  });

  it("keeps tokens out of every frame even when Slack echoes them back", async () => {
    const { adapter, mock } = await ready();
    mock.on("chat.postMessage", () => ({ ok: false, error: `weird_${BOT_TOKEN}` }));
    mock.on("users.info", () => ({ ok: false, error: APP_TOKEN }));
    adapter.send({ t: "transport/deliver", obligationId: "ob-t", externalChatId: "C1", lane: { kind: "thread", name: "a" }, text: "t", idempotencyKey: "kt" });
    mock.event({ type: "message", channel: "C1", channel_type: "channel", user: "U3", text: "x", ts: "1700000700.000000" });
    await adapter.waitFor((frame) => frame.t === "transport/reject");
    await adapter.waitFor((frame) => frame.t === "transport/ingress");
    adapter.send({ t: "transport/shutdown" });
    await adapter.exited;
    expect(adapter.transcript).not.toContain("secretbot");
    expect(adapter.transcript).not.toContain("secretapp");
  });
});
