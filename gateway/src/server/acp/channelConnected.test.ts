// @vitest-environment node
import { spawn } from "node:child_process";
import { mkdtemp, readFile, writeFile, rm, stat } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createClient } from "@libsql/client";
import { WebSocket } from "ws";
import { createHeadlessGatewayServer } from "../gateway/headless";
import { makeAcpAuthorizer } from "./authority";
import { migrateGatewayStore } from "../store/migrations";
import { applyDomain2DurableTestSchema } from "../../test/domain2DurableTestDb";
import { issueBearerToken } from "../identity/bearer";
import { Kind, Locality, Tier } from "@shared/types";
import { parseAcpWire } from "./wire";

// Opt-in native test binary; no system daemon, provider account or host gateway_credentials.
const binary = process.env.ACP_CHANNEL_CORE_FIXTURE;
const nativePermissionId = /"permission_response":\{"id":9007199254740993(?=[,}])/;
it("does not mistake an unrelated extension's numeric prefix for the native permission ID", () => {
  const rounded = '{"opaque":900719925474099312345678901234567890,"permission_response":{"id":9007199254740992,"result":{}}}';
  expect(rounded).toContain("9007199254740993");
  expect(rounded).not.toMatch(nativePermissionId);
});
async function fixture() {
  const home = await mkdtemp(join(tmpdir(), "nexus-acp-channel-proof-"));
  const db = createClient({ url: ":memory:" });
  const child = spawn(binary!, ["--ignored", "--exact", "disposable_core_channel_endpoint_fixture", "--nocapture"], {
    env: { PATH: process.env.PATH, HOME: home, TMPDIR: tmpdir(), NEXUS_HOME: home, ACP_CHANNEL_PROOF_HOME: home },
    stdio: ["ignore", "pipe", "pipe"],
  });
  let log = "";
  let spawnFailure: Error | undefined;
  for (const stream of [child.stdout, child.stderr]) stream.on("data", chunk => { log = (log + String(chunk)).slice(-65536); });
  const exited = new Promise<number | null>((resolve, reject) => { child.once("error", error => { spawnFailure = error; reject(error); }); child.once("exit", resolve); });
  void exited.catch(() => undefined);
  let server: Awaited<ReturnType<typeof createHeadlessGatewayServer>> | undefined;
  const clients: WebSocket[] = [];
  const close = async () => {
    const errors: unknown[] = [];
    try { await server?.shutdown(); } catch (error) { errors.push(error); }
    for (const ws of clients) ws.terminate();
    await writeFile(join(home, "stop"), "stop");
    let reaped = false; let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      const code = await Promise.race([exited, new Promise<never>((_, reject) => { timer = setTimeout(() => reject(new Error("disposable Core fixture did not join; retained proof home")), 70_000); })]);
      reaped = true; expect(code, log).toBe(0);
    } catch (error) { errors.push(error); }
    finally { clearTimeout(timer); db.close(); if (reaped) await rm(home, { recursive: true, force: true }); }
    if (errors.length) throw new AggregateError(errors, "disposable ACP proof cleanup failed");
  };
  try {
    let ready: { version: number; binding: { agentId: string; runtimeId: string; sessionId: string }; caller: { name: string; project: string; agentId: string; runtimeId: string; sessionId: string; clientKey: string } } | undefined;
    await vi.waitFor(async () => {
      if (spawnFailure) throw spawnFailure;
      if (child.exitCode !== null) throw new Error(`disposable Core fixture failed: ${log}`);
      ready = JSON.parse(await readFile(join(home, "proof-ready.json"), "utf8")); expect(ready?.version).toBe(1);
    }, { timeout: 20_000 });
    if (process.platform !== "win32") expect((await stat(join(home, "proof-ready.json"))).mode & 0o777).toBe(0o600);
    const { binding, caller } = ready!;
    await migrateGatewayStore(db);
    await applyDomain2DurableTestSchema(db);
    await db.batch([
      { sql: "INSERT INTO identities(agent_id,name,role,tier,metadata_json,updated_at) VALUES(?,?,'default','agent','{}',1)", args: [binding.agentId, caller.name] },
      { sql: "INSERT INTO runtime_descriptors(runtime_id,agent_id,session_id,harness,mode,status,updated_at) VALUES(?,?,?,'fixture','headless','online',1)", args: [binding.runtimeId, binding.agentId, binding.sessionId] },
    ], "write");
    const actor = { ...caller, credentialFacet: "machine" as const, kind: Kind.Agent, locality: Locality.Local, tier: Tier.Agent };
    const scopes = ["agent:read", "message:send", "agent:configure"];
    const token = (await issueBearerToken({ actor: { ...actor, scopes }, scopes }, { db, now: Date.now })).accessToken;
    server = await createHeadlessGatewayServer({
      acp: { authorize: makeAcpAuthorizer({ db: async () => db, canonicalDb: () => db, authMode: "remote" }), nexusHome: home },
      apiV1: async () => new Response(null, { status: 404 }), aguiObserve: async () => new Response(null, { status: 404 }),
      webuiApi: async () => new Response(null, { status: 404 }), networkMcp: async () => new Response(null, { status: 404 }),
    }, { async startHooks() { return undefined; }, async startProjection() {}, async stopProjection() {}, async stopHooks() {} });
    await new Promise<void>(resolve => server!.listen(0, "127.0.0.1", resolve));
    const base = `ws://127.0.0.1:${(server.address() as { port: number }).port}/api/v1/agents/${binding.agentId}/acp?expectedSessionId=${binding.sessionId}`;
    const connect = async (credential = token) => {
      const ws = new WebSocket(base, { headers: { authorization: `Bearer ${credential}` } }); clients.push(ws); ws.on("error", () => {});
      const frames: string[] = []; ws.on("message", bytes => frames.push(bytes.toString()));
      await new Promise<void>((resolve, reject) => { ws.once("open", resolve); ws.once("error", reject); });
      return { ws, frames };
    };
    return { home, binding, token, actor, db, connect, close, stopCore: async () => { await writeFile(join(home, "stop"), "stop"); expect(await exited, log).toBe(0); } };
  } catch (error) { await close(); throw error; }
}

describe.skipIf(!binary)("native Core → Gateway ACP permission proof", () => {
  it.each(["selected", "cancelled"])("keeps prompt pending until an exact %s permission answer and joins Core shutdown", async outcome => {
    const f = await fixture();
    try {
      const { ws, frames } = await f.connect();
      ws.send('{"jsonrpc":"2.0","id":1e0,"method":"session/prompt","params":{"sessionId":"primary","prompt":[{"type":"text","text":"fixture 界"}],"_meta":{"opaque":900719925474099312345678901234567890,"nullable":null}}}');
      await vi.waitFor(() => expect(frames.some(raw => parseAcpWire(raw).method === "session/request_permission")).toBe(true));
      expect(frames.some(raw => parseAcpWire(raw).kind === "response")).toBe(false);
      const raw = frames.find(raw => parseAcpWire(raw).method === "session/request_permission")!;
      const callback = JSON.parse(raw); expect(typeof callback.id).toBe("string");
      expect(callback.params.options).toEqual([{ optionId: "allow-once", name: "Allow once", kind: "allow_once" }]);
      ws.send(JSON.stringify({ jsonrpc: "2.0", id: callback.id, result: { outcome: outcome === "selected" ? { outcome, optionId: "allow-once" } : { outcome } } }));
      await vi.waitFor(() => expect(frames.some(raw => parseAcpWire(raw).kind === "response")).toBe(true));
      const response = frames.find(raw => parseAcpWire(raw).kind === "response")!;
      expect(response).toContain('"id":1e0'); expect(response).toContain("900719925474099312345678901234567890");
      expect(response).toMatch(nativePermissionId);
      expect(JSON.parse(response).result.stopReason).toBe(outcome === "selected" ? "end_turn" : "cancelled");
      await f.stopCore(); await vi.waitFor(() => expect(ws.readyState).toBe(WebSocket.CLOSED));
    } finally { await f.close(); }
  }, 100_000);
  it("blocks foreign scoped callers without stealing the pending native permission", async () => {
    const f = await fixture();
    try {
      const { ws, frames } = await f.connect();
      ws.send('{"jsonrpc":"2.0","id":"pending","method":"session/prompt","params":{"sessionId":"primary","prompt":[]}}');
      await vi.waitFor(() => expect(frames.some(raw => parseAcpWire(raw).method === "session/request_permission")).toBe(true));
      const scopes = ["agent:read", "message:send", "agent:configure"];
      const foreign = (await issueBearerToken({ actor: { ...f.actor, agentId: "foreign", sessionId: "foreign", runtimeId: "foreign", clientKey: "foreign", scopes }, scopes }, { db: f.db, now: Date.now })).accessToken;
      await expect(f.connect(foreign)).rejects.toThrow();
      const callback = JSON.parse(frames.find(raw => parseAcpWire(raw).method === "session/request_permission")!);
      ws.send(JSON.stringify({ jsonrpc: "2.0", id: callback.id, result: { outcome: { outcome: "cancelled" } } }));
      await vi.waitFor(() => expect(frames.some(raw => parseAcpWire(raw).kind === "response")).toBe(true));
      expect(JSON.parse(frames.find(raw => parseAcpWire(raw).kind === "response")!).result.stopReason).toBe("cancelled");
    } finally { await f.close(); }
  }, 100_000);
  it.each(["not-offered", "revoked"])("rejects a %s permission reply without reporting native approval", async mode => {
    const f = await fixture();
    try {
      const { ws, frames } = await f.connect();
      ws.send('{"jsonrpc":"2.0","id":"pending","method":"session/prompt","params":{"sessionId":"primary","prompt":[]}}');
      await vi.waitFor(() => expect(frames.some(raw => parseAcpWire(raw).method === "session/request_permission")).toBe(true));
      const callback = JSON.parse(frames.find(raw => parseAcpWire(raw).method === "session/request_permission")!);
      if (mode === "revoked") await f.db.execute("UPDATE gateway_credentials SET revoked_at=1 WHERE kind='bearer'");
      ws.send(JSON.stringify({ jsonrpc: "2.0", id: callback.id, result: { outcome: { outcome: "selected", optionId: mode === "not-offered" ? "unoffered-approval" : "allow-once" } } }));
      await vi.waitFor(() => expect(ws.readyState).toBe(WebSocket.CLOSED));
      expect(frames.filter(raw => parseAcpWire(raw).kind === "response").some(raw => JSON.parse(raw).result?.stopReason === "end_turn")).toBe(false);
    } finally { await f.close(); }
  }, 100_000);
});
