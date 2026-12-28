// @vitest-environment node
import { createServer } from "node:http";
import { createClient } from "@libsql/client";
import { WebSocket } from "ws";
import { migrateGatewayStore } from "../store/migrations";
import { applyGatewayDurableTestSchema } from "../../test/domain2DurableTestDb";
import { seedTestIdentity, seedTestRuntime } from "../store/tests/durableTestSchema";
import { issueBearerToken } from "../identity/bearer";
import { registerHuman } from "../identity/human";
import type { CommandIntentSender } from "../api/http";
import { Kind, Tier } from "@shared/types";
import { makeAcpAuthorizer } from "./authority";
import { createAcpWebSocketTransport } from "./channel";
import { attachAguiWsUpgrade } from "../agui/ws.mjs";

const prompt = '{"jsonrpc":"2.0","id":"prompt","method":"session/prompt","params":{"sessionId":"primary","prompt":[]}}';
const update = '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"primary","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"private"}}}}';
const newSession = '{"jsonrpc":"2.0","id":"new","method":"session/new","params":{"cwd":"/fixture/workspace","mcpServers":[]}}';
const cancel = '{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"primary"}}';
async function fixture(options: { publicOrigin?: string } = {}) {
  const db = createClient({ url: ":memory:" }); await migrateGatewayStore(db); await applyGatewayDurableTestSchema(db); let now = 10_000;
  await seedTestIdentity(db, { agentId: "a", name: "target", tier: "agent", metadataJson: '{"ownerAgentId":"owner"}', updatedAt: 1 });
  await seedTestRuntime(db, { runtimeId: "r", agentId: "a", sessionId: "s", harness: "claude", mode: "headless", status: "online", updatedAt: 1 });
  const sent: string[] = []; let receive: ((raw: string | null) => void) | undefined;
  const open = vi.fn(async () => ({
    profile: { target: { agentId: "a", runtimeId: "r", sessionId: "s", conversationId: "primary" }, backend: "native-acp" as const, sendMethods: [], limitations: [] },
    async send(raw: string) { sent.push(raw); }, async receive(): Promise<string | null> { return new Promise(resolve => { receive = resolve; }); },
    async close() { receive?.(null); },
  }));
  const acp = createAcpWebSocketTransport({ authorize: makeAcpAuthorizer({ db: async () => db, canonicalDb: () => db, authMode: "remote", now: () => now }), open });
  const server = createServer(); const upgrades = await attachAguiWsUpgrade(server, { acpTransport: acp, publicOrigin: options.publicOrigin });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  const origin = `http://127.0.0.1:${(server.address() as { port: number }).port}`;
  const clients: WebSocket[] = [];
  const connect = async (headers: Record<string, string>, protocols?: string[], bootstrap=false) => {
    const ws = new WebSocket(origin.replace("http:", "ws:") + "/api/v1/agents/a/acp?expectedSessionId=s"+(bootstrap?'&intent=initial-launch-authentication':''), protocols, { headers });
    clients.push(ws); ws.on("error", () => {}); const frames: string[] = []; ws.on("message", data => frames.push(data.toString()));
    await new Promise<void>((resolve, reject) => { ws.once("open", resolve); ws.once("error", reject); });
    return { ws, frames };
  };
  const bearer = async (actor = "owner", scopes = ["agent:read", "message:send", "agent:configure"], tier:Tier=Tier.Agent) => (await issueBearerToken({ actor: {
    name: actor, project: "default", agentId: actor, kind: Kind.Agent, tier, scopes, credentialFacet: "machine",
  }, scopes }, { db, now: () => now })).accessToken;
  const human = async () => {
    let id = 0;
    const login = await registerHuman({ name: "operator", password: "disposable-password" }, {
      db, now: () => now, genId: () => `acp_ws_human_${++id}`,
      commands: { submit: async () => ({ sessionId: "s_human" }) } as unknown as CommandIntentSender,
    });
    return { origin, cookie: `nexus_human=${login.cookieToken}; nexus_csrf=proof` };
  };
  return { db, origin, open, sent, connect, bearer, human, advance: () => { now += 60 * 60 * 1000; },
    emit: () => receive?.(update), close: async () => {
      await upgrades.shutdown(); for (const ws of clients) ws.terminate();
      await new Promise<void>(resolve => server.close(() => resolve())); db.close();
    },
  };
}

describe("real-socket ACP current authority", () => {
  it("never forwards send_queued_now from an owning agent; a human operator may press it", async () => {
    const sendNow = '{"jsonrpc":"2.0","id":"now","method":"_nexus/session/send_queued_now","params":{"sessionId":"primary"}}';
    const f = await fixture();
    try {
      const { ws } = await f.connect({ authorization: `Bearer ${await f.bearer()}` });
      ws.send(prompt); await vi.waitFor(() => expect(f.sent).toEqual([prompt]));
      ws.send(sendNow);
      await vi.waitFor(() => expect(f.sent.length > 1 || ws.readyState === WebSocket.CLOSED).toBe(true));
      expect(f.sent).toEqual([prompt]);
      const human = await f.human();
      const operator = await f.connect(human, ["nexus-acp-v1", "nexus-csrf.proof"]);
      operator.ws.send(sendNow); await vi.waitFor(() => expect(f.sent).toContain(sendNow));
    } finally { await f.close(); }
  });
  it("rechecks bootstrap admin before output and creation attach before helper forwarding", async () => {
    for (const missing of ['agent:admin','agent:attach']) {
      const f=await fixture();
      try {
        const scopes=['agent:read','message:send','agent:configure','agent:admin','agent:attach'];
        const {ws,frames}=await f.connect({authorization:`Bearer ${await f.bearer('owner',scopes,Tier.Admin)}`},undefined,true);
        await f.db.execute({sql:'UPDATE gateway_credentials SET scopes_json=? WHERE kind=\'bearer\'',args:[JSON.stringify(scopes.filter(scope=>scope!==missing))]});
        if (missing==='agent:admin') f.emit();
        else ws.send('{"jsonrpc":"2.0","id":-0,"method":"_nexus/resume_initial_launch","params":{}}');
        await vi.waitFor(()=>expect(ws.readyState).toBe(WebSocket.CLOSED));
        expect(frames).toEqual([]);expect(f.sent).toEqual([]);
      } finally {await f.close();}
    }
  });
  it("does not forward cancel after configuration authority is withdrawn", async () => {
    const f = await fixture();
    try {
      const { ws } = await f.connect({ authorization: `Bearer ${await f.bearer()}` });
      await f.db.execute({ sql: "UPDATE gateway_credentials SET scopes_json=? WHERE kind='bearer'", args: [JSON.stringify(["agent:read", "message:send"])] });
      ws.send(prompt); await vi.waitFor(() => expect(f.sent).toEqual([prompt]));
      ws.send(cancel);
      await vi.waitFor(() => expect(f.sent.length > 1 || ws.readyState === WebSocket.CLOSED).toBe(true));
      expect(f.sent).toEqual([prompt]);
      expect(ws.readyState).toBe(WebSocket.CLOSED);
    } finally { await f.close(); }
  });
  it("retains explicit cancel authority when only new message sending is withdrawn", async () => {
    const f = await fixture();
    try {
      const { ws } = await f.connect({ authorization: `Bearer ${await f.bearer()}` });
      await f.db.execute({ sql: "UPDATE gateway_credentials SET scopes_json=? WHERE kind='bearer'", args: [JSON.stringify(["agent:read", "agent:configure"])] });
      ws.send(cancel);
      await vi.waitFor(() => expect(f.sent.length > 0 || ws.readyState === WebSocket.CLOSED).toBe(true));
      expect(f.sent).toEqual([cancel]);
      expect(ws.readyState).toBe(WebSocket.OPEN);
      ws.send(prompt); await vi.waitFor(() => expect(ws.readyState).toBe(WebSocket.CLOSED));
      expect(f.sent).toEqual([cancel]);
    } finally { await f.close(); }
  });
  it("requires explicit attachment authority before forwarding session creation", async () => {
    const f = await fixture();
    try {
      const { ws } = await f.connect({ authorization: `Bearer ${await f.bearer()}` });
      ws.send(newSession);
      await vi.waitFor(() => expect(f.sent.length > 0 || ws.readyState === WebSocket.CLOSED).toBe(true));
      expect(f.sent).toEqual([]);
      expect(ws.readyState).toBe(WebSocket.CLOSED);
    } finally { await f.close(); }
  });
  it("rechecks session-creation authority on every dispatch without weakening prompt control", async () => {
    const f = await fixture();
    try {
      const { ws } = await f.connect({ authorization: `Bearer ${await f.bearer("owner", ["agent:read", "message:send", "agent:configure", "agent:attach"])}` });
      ws.send(newSession);
      await vi.waitFor(() => expect(f.sent).toEqual([newSession]));
      await f.db.execute({ sql: "UPDATE gateway_credentials SET scopes_json=? WHERE kind='bearer'", args: [JSON.stringify(["agent:read", "message:send", "agent:configure"])] });
      ws.send(prompt);
      await vi.waitFor(() => expect(f.sent).toEqual([newSession, prompt]));
      const next = newSession.replace('"id":"new"', '"id":"new-again"');
      ws.send(next);
      await vi.waitFor(() => expect(f.sent.length > 2 || ws.readyState === WebSocket.CLOSED).toBe(true));
      expect(f.sent).toEqual([newSession, prompt]);
      expect(ws.readyState).toBe(WebSocket.CLOSED);
    } finally { await f.close(); }
  });
  it.each(["revoked", "expired", "acl", "runtime"])("rejects input after %s without another backend effect", async kind => {
    const f = await fixture();
    try {
      const { ws } = await f.connect({ authorization: `Bearer ${await f.bearer()}` });
      if (kind === "revoked") await f.db.execute("UPDATE gateway_credentials SET revoked_at=10001 WHERE kind='bearer'");
      if (kind === "expired") f.advance();
      if (kind === "acl") await f.db.execute(`UPDATE identities_metadata_v1 SET metadata_json='{"ownerAgentId":"foreign"}'`);
      if (kind === "runtime") await f.db.execute("UPDATE core_shared_runtime_status_v1 SET runtime_id='successor'");
      ws.send(prompt); await vi.waitFor(() => expect(ws.readyState).toBe(WebSocket.CLOSED)); expect(f.sent).toEqual([]);
    } finally { await f.close(); }
  });
  it("does not disclose a native update after current access is revoked", async () => {
    const f = await fixture();
    try {
      const { ws, frames } = await f.connect({ authorization: `Bearer ${await f.bearer()}` });
      await f.db.execute("UPDATE gateway_credentials SET revoked_at=10001 WHERE kind='bearer'"); f.emit();
      await vi.waitFor(() => expect(ws.readyState).toBe(WebSocket.CLOSED)); expect(frames).toEqual([]);
    } finally { await f.close(); }
  });
  it("rejects a read-only bearer or viewer before obtaining controller attachment", async () => {
    const f = await fixture();
    try {
      await expect(f.connect({ authorization: `Bearer ${await f.bearer("owner", ["agent:read"])}` })).rejects.toThrow();
      await f.db.execute(`UPDATE identities_metadata_v1 SET metadata_json='{"ownerAgentId":"owner","accessGrants":[{"principalAgentId":"viewer","principalName":"viewer","principalProject":"default","role":"viewer"}]}'`);
      await expect(f.connect({ authorization: `Bearer ${await f.bearer("viewer")}` })).rejects.toThrow(); expect(f.open).not.toHaveBeenCalled();
    } finally { await f.close(); }
  });
  it("enforces cookie origin and matching CSRF subprotocol before upgrade", async () => {
    const f = await fixture();
    try {
      const headers = await f.human();
      await expect(f.connect(headers)).rejects.toThrow();
      await expect(f.connect({ ...headers, origin: "http://foreign.invalid" }, ["nexus-acp-v1", "nexus-csrf.proof"])).rejects.toThrow();
      await expect(f.connect({ ...headers, "x-nexus-csrf": "proof" })).rejects.toThrow();
      expect(f.open).not.toHaveBeenCalled();
      const { ws } = await f.connect(headers, ["nexus-acp-v1", "nexus-csrf.proof"]);
      expect(ws.protocol).toBe("nexus-acp-v1"); ws.send(prompt); await vi.waitFor(() => expect(f.sent).toEqual([prompt]));
    } finally { await f.close(); }
  });
  it("does not switch a deleted-cookie session to a still-valid bearer", async () => {
    const f = await fixture();
    try {
      const headers = { ...await f.human(), authorization: `Bearer ${await f.bearer()}` };
      const { ws } = await f.connect(headers, ["nexus-acp-v1", "nexus-csrf.proof"]);
      await f.db.execute("DELETE FROM gateway_human_session"); ws.send(prompt);
      await vi.waitFor(() => expect(ws.readyState).toBe(WebSocket.CLOSED)); expect(f.sent).toEqual([]);
    } finally { await f.close(); }
  });
  it("accepts the configured HTTPS public origin behind TLS termination, not spoofed forwarding", async () => {
    const f = await fixture({ publicOrigin: "https://gateway.example" });
    try {
      const headers = { ...await f.human(), origin: "https://gateway.example", "x-forwarded-proto": "http", "x-forwarded-host": "untrusted.invalid" };
      const { ws } = await f.connect(headers, ["nexus-acp-v1", "nexus-csrf.proof"]);
      ws.send(prompt); await vi.waitFor(() => expect(f.sent).toEqual([prompt]));
      await expect(f.connect({ ...headers, origin: "https://foreign.invalid", "x-forwarded-proto": "https", "x-forwarded-host": "foreign.invalid" }, ["nexus-acp-v1", "nexus-csrf.proof"])).rejects.toThrow();
    } finally { await f.close(); }
  });
  it("never treats forwarded scheme/host headers as trusted public origin configuration", async () => {
    const f = await fixture();
    try {
      await expect(f.connect({ ...await f.human(), origin: "https://gateway.example", "x-forwarded-proto": "https", "x-forwarded-host": "gateway.example" }, ["nexus-acp-v1", "nexus-csrf.proof"])).rejects.toThrow();
      expect(f.open).not.toHaveBeenCalled();
    } finally { await f.close(); }
  });
});
