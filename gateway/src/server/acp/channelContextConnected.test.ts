// @vitest-environment node
import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdtemp, readdir, readFile, writeFile, rm, stat } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { Client } from "@libsql/client";
import { WebSocket } from "ws";
import { createHeadlessGatewayServer } from "../gateway/headless";
import { issueBearerToken } from "../identity/bearer";
import { createGatewayStore } from "../store/client";
import { gatewayAcpContextAliasesEnabled } from "../store/config";
import { Kind, Locality, Tier } from "@shared/types";
import { makeAcpAuthorizer } from "./authority";
import { makeAcpContextOwnerResolver } from "./contextOwner";
import { initializeAcpContextStore, readAcpStoreInstance } from "./contextStore";
import { ACP_CONTEXT_ALIAS_METHOD, ACP_CONTEXT_RESOLVE_METHOD, ACP_INTERNAL_PREFIX, makeAcpContextWiring } from "./contextWiring";
import { createSessionAcpBackend } from "./session";
import { parseAcpWire } from "./wire";

// Opt-in native test binary; no system daemon, provider account or host gateway_credentials. Same
// binary as channelConnected.test.ts, its context-descriptor fixture: an engine-backed driver
// built with a harness id and public secondary creation granted in the disposable home.
const binary = process.env.ACP_CHANNEL_CORE_FIXTURE;
const ALIAS = /^acp_[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/;
// 2^53 + 1 and 2^53 + 3: neither survives a JS Number round trip.
const NEW_ID = "9007199254740993";
const RESOLVE_ID = "9007199254740995";
const EARLY_ID = "9007199254740992";
const ALIAS_COLUMNS = ["agent_id", "alias", "backend_id", "created_at", "native_context_id", "native_owner_generation", "owner_id", "owner_namespace", "project", "provenance", "runtime_id", "session_id"];
const INITIALIZE = '{"jsonrpc":"2.0","id":"init","method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{"session":{"configOptions":{"boolean":{}}}}}}';

/** `seam: false` runs the legacy endpoint fixture, whose driver has no harness id. */
async function fixture(flag: boolean, { seam = true } = {}) {
  const home = await mkdtemp(join(tmpdir(), "nexus-acp-context-proof-"));
  // The Core fixture requires an empty home, so the Gateway store lives beside it.
  const storeHome = await mkdtemp(join(tmpdir(), "nexus-acp-context-store-"));
  let db: Client | undefined;
  const name = seam ? "disposable_core_channel_context_fixture" : "disposable_core_channel_endpoint_fixture";
  // One disposable Core process at a time in this home; `restart` replaces it in place.
  const start = () => {
    const child = spawn(binary!, ["--ignored", "--exact", name, "--nocapture"], {
      env: { PATH: process.env.PATH, HOME: home, TMPDIR: tmpdir(), NEXUS_HOME: home, ACP_CHANNEL_PROOF_HOME: home },
      stdio: ["ignore", "pipe", "pipe"],
    });
    const core = { child, log: "", spawnFailure: undefined as Error | undefined, exited: undefined as unknown as Promise<number | null> };
    for (const stream of [child.stdout, child.stderr]) stream.on("data", chunk => { core.log = (core.log + String(chunk)).slice(-65536); });
    core.exited = new Promise<number | null>((resolve, reject) => { child.once("error", error => { core.spawnFailure = error; reject(error); }); child.once("exit", resolve); });
    void core.exited.catch(() => undefined);
    return core;
  };
  let core = start();
  type Ready = { version: number; workspace?: string; binding: { agentId: string; runtimeId: string; sessionId: string }; caller: { name: string; project: string; agentId: string; runtimeId: string; sessionId: string; clientKey: string } };
  const awaitReady = async () => {
    let ready: Ready | undefined;
    await vi.waitFor(async () => {
      if (core.spawnFailure) throw core.spawnFailure;
      if (core.child.exitCode !== null) throw new Error(`disposable Core fixture failed: ${core.log}`);
      ready = JSON.parse(await readFile(join(home, "proof-ready.json"), "utf8")); expect(ready?.version).toBe(1);
    }, { timeout: 20_000 });
    return ready!;
  };
  /** Ask the current Core to stop and await its exit code; throws only if it never joins. */
  const stopCore = async () => {
    await writeFile(join(home, "stop"), "stop");
    let timer: ReturnType<typeof setTimeout> | undefined;
    try { return await Promise.race([core.exited, new Promise<never>((_, reject) => { timer = setTimeout(() => reject(new Error("disposable Core fixture did not join; retained proof home")), 70_000); })]); }
    finally { clearTimeout(timer); }
  };
  let server: Awaited<ReturnType<typeof createHeadlessGatewayServer>> | undefined;
  const clients: WebSocket[] = [];
  const close = async () => {
    const errors: unknown[] = [];
    try { await server?.shutdown(); } catch (error) { errors.push(error); }
    for (const ws of clients) ws.terminate();
    let reaped = false;
    try { const code = await stopCore(); reaped = true; expect(code, core.log).toBe(0); } catch (error) { errors.push(error); }
    finally {
      db?.close();
      if (reaped) await rm(home, { recursive: true, force: true });
      await rm(storeHome, { recursive: true, force: true });
    }
    if (errors.length) throw new AggregateError(errors, "disposable ACP context proof cleanup failed");
  };
  /**
   * Replace the Core process in the same home: a new engine, Bridge and native connection.
   * The Gateway and its store (with every alias row) keep running unchanged.
   */
  const restart = async () => {
    expect(await stopCore(), core.log).toBe(0);
    for (const entry of await readdir(home)) await rm(join(home, entry), { recursive: true, force: true });
    core = start(); await awaitReady();
  };
  try {
    const ready = await awaitReady();
    if (process.platform !== "win32") expect((await stat(join(home, "proof-ready.json"))).mode & 0o777).toBe(0o600);
    const { binding, caller } = ready;
    expect(typeof ready.workspace).toBe(seam ? "string" : "undefined");
    const workspace = ready.workspace ?? home;
    // A file store: the registry and component initialisation use write transactions.
    const store = db = await createGatewayStore({ url: `file:${join(storeHome, "gateway.db")}` });
    await store.batch([
      { sql: "INSERT INTO identities(agent_id,name,role,tier,metadata_json,updated_at) VALUES(?,?,'default','agent','{}',1)", args: [binding.agentId, caller.name] },
      { sql: "INSERT INTO runtime_descriptors(runtime_id,agent_id,session_id,harness,mode,status,updated_at) VALUES(?,?,?,'fixture','headless','online',1)", args: [binding.runtimeId, binding.agentId, binding.sessionId] },
    ], "write");
    const actor = { ...caller, credentialFacet: "machine" as const, kind: Kind.Agent, locality: Locality.Local, tier: Tier.Agent };
    // session/new is the `create` operation, which also requires agent:attach.
    const scopes = ["agent:read", "message:send", "agent:configure", "agent:attach"];
    // Each issue is a new bearer family, which is a distinct slice-1 owner.
    const issue = () => issueBearerToken({ actor: { ...actor, scopes }, scopes }, { db: store, now: Date.now });
    const deps = { db: async () => store, canonicalDb: () => store, authMode: "remote" as const };
    const logs: string[] = [];
    // The same composition gatewayAcpOptions builds, bound to this disposable home and store.
    const context = gatewayAcpContextAliasesEnabled(flag ? { NEXUS_ACP_CONTEXT_ALIASES: "1" } : {}) ? makeAcpContextWiring({
      db: store, storeInstanceId: await initializeAcpContextStore(store),
      resolveOwner: makeAcpContextOwnerResolver({ ...deps, storeInstanceId: () => readAcpStoreInstance(store) }),
      state: createSessionAcpBackend({ nexusHome: home }).state,
      log: code => { logs.push(code); },
    }) : undefined;
    expect(context !== undefined).toBe(flag);
    server = await createHeadlessGatewayServer({
      acp: { authorize: makeAcpAuthorizer(deps), nexusHome: home, ...(context ? { context } : {}) },
      apiV1: async () => new Response(null, { status: 404 }), aguiObserve: async () => new Response(null, { status: 404 }),
      webuiApi: async () => new Response(null, { status: 404 }), networkMcp: async () => new Response(null, { status: 404 }),
    }, { async startHooks() { return undefined; }, async startProjection() {}, async stopProjection() {}, async stopHooks() {} });
    await new Promise<void>(resolve => server!.listen(0, "127.0.0.1", resolve));
    const base = `ws://127.0.0.1:${(server.address() as { port: number }).port}/api/v1/agents/${binding.agentId}/acp?expectedSessionId=${binding.sessionId}`;
    const connect = async (credential: string) => {
      const ws = new WebSocket(base, { headers: { authorization: `Bearer ${credential}` } }); clients.push(ws); ws.on("error", () => {});
      const frames: string[] = []; ws.on("message", bytes => frames.push(bytes.toString()));
      await new Promise<void>((resolve, reject) => { ws.once("open", resolve); ws.once("error", reject); ws.once("unexpected-response", () => reject(new Error("upgrade refused"))); });
      return { ws, frames };
    };
    const endpointToken = (JSON.parse(await readFile(join(home, "daemon-ipc-endpoint.json"), "utf8")) as { token: string }).token;
    return { binding, workspace, db: store, issue, connect, logs, endpointToken, close, restart };
  } catch (error) { await close(); throw error; }
}

type Frames = string[];
const responseTo = (frames: Frames, idJson: string) => frames.find(raw => { const f = parseAcpWire(raw); return f.kind === "response" && f.idJson === idJson; });
const aliasNotices = (frames: Frames) => frames.filter(raw => parseAcpWire(raw).method === ACP_CONTEXT_ALIAS_METHOD);
const internal = (frames: Frames) => frames.filter(raw => parseAcpWire(raw).method?.startsWith(ACP_INTERNAL_PREFIX));
const newSession = (workspace: string, idJson = NEW_ID) => `{"jsonrpc":"2.0","id":${idJson},"method":"session/new","params":{"cwd":${JSON.stringify(workspace)},"mcpServers":[]}}`;
const resolveRequest = (idJson: string, alias: string) => `{"jsonrpc":"2.0","id":${idJson},"method":"${ACP_CONTEXT_RESOLVE_METHOD}","params":{"alias":${JSON.stringify(alias)}}}`;

/**
 * initialize then session/new over one live channel; returns the public context-* id.
 * `alongside` is sent immediately after session/new, normally while it is still outstanding.
 */
async function create(client: { ws: WebSocket; frames: Frames }, workspace: string, alongside?: string, idJson = NEW_ID) {
  client.ws.send(INITIALIZE);
  await vi.waitFor(() => expect(responseTo(client.frames, '"init"')).toBeDefined(), { timeout: 15_000 });
  expect(JSON.parse(responseTo(client.frames, '"init"')!).result.protocolVersion).toBe(1);
  client.ws.send(newSession(workspace, idJson));
  if (alongside) client.ws.send(alongside);
  await vi.waitFor(() => expect(responseTo(client.frames, idJson)).toBeDefined(), { timeout: 15_000 });
  const raw = responseTo(client.frames, idJson)!;
  // The id lexeme (>2^53, or an explicit null) is preserved end to end, through Core's internal id rewrite.
  expect(raw).toContain(`"id":${idJson}`);
  const sessionId: unknown = JSON.parse(raw).result?.sessionId;
  expect(typeof sessionId === "string" && /^context-.+/.test(sessionId), raw).toBe(true);
  return { sessionId: sessionId as string, response: raw };
}
async function resolve(client: { ws: WebSocket; frames: Frames }, idJson: string, alias: string) {
  client.ws.send(resolveRequest(idJson, alias));
  await vi.waitFor(() => expect(responseTo(client.frames, idJson)).toBeDefined(), { timeout: 15_000 });
  const raw = responseTo(client.frames, idJson)!;
  expect(raw).toContain(`"id":${idJson}`);
  return { raw, value: JSON.parse(raw) as { result?: Record<string, unknown>; error?: { code: number; message: string } } };
}
async function closed(ws: WebSocket) {
  ws.close();
  await vi.waitFor(() => expect(ws.readyState).toBe(WebSocket.CLOSED), { timeout: 15_000 });
}

describe.skipIf(!binary)("native Core → Gateway ACP context alias proof", () => {
  it("registers, discloses and resolves an owned alias for a real native session/new, flag on", async () => {
    const f = await fixture(true);
    try {
      const first = await f.issue();
      // (a) The Gateway accepted Core's negotiated ACK: with context on, an ACK without the
      // seam fails the upgrade closed (channel.ts), so an open socket proves acceptance.
      const a = await f.connect(first.accessToken);
      // (b) + (f): session/new id 2^53+1 with a Gateway-local resolve id 2^53 sent behind it.
      // A Number-keyed map would conflate them; each reply carries its own exact lexeme.
      const created = await create(a, f.workspace, resolveRequest(EARLY_ID, `acp_${randomUUID()}`));
      await vi.waitFor(() => expect(responseTo(a.frames, EARLY_ID)).toBeDefined(), { timeout: 15_000 });
      const early = responseTo(a.frames, EARLY_ID)!;
      expect(early).toContain(`"id":${EARLY_ID}`);
      expect(early).not.toContain(NEW_ID);
      // (c) Exactly one alias notification, after the response, for that sessionId.
      await vi.waitFor(() => expect(aliasNotices(a.frames)).toHaveLength(1), { timeout: 15_000 });
      const notice = aliasNotices(a.frames)[0]!;
      expect(a.frames.indexOf(notice)).toBeGreaterThan(a.frames.indexOf(created.response));
      const params = JSON.parse(notice).params as Record<string, unknown>;
      expect(Object.keys(params).sort()).toEqual(["alias", "sessionId"]);
      expect(params.sessionId).toBe(created.sessionId);
      expect(params.alias).toMatch(ALIAS);
      const alias = params.alias as string;

      // (h) One row, closed shape, owned by this bearer family, carrying no secret.
      const rows = (await f.db.execute("SELECT * FROM gateway_acp_context_aliases")).rows;
      expect(rows).toHaveLength(1);
      const row = rows[0]!;
      expect(Object.keys(row).sort()).toEqual(ALIAS_COLUMNS);
      expect({ ...row }).toMatchObject({
        alias, owner_namespace: "bearer-family", owner_id: first.familyId, project: "demo",
        agent_id: f.binding.agentId, backend_id: "fixture-backend", runtime_id: f.binding.runtimeId, session_id: f.binding.sessionId,
        native_context_id: "fake-session-1-secondary-2", provenance: "native-session-new",
      });
      expect(row.native_owner_generation).toMatch(/^b_[0-9a-f]+$/);
      expect(typeof row.created_at).toBe("number");
      const stored = JSON.stringify(row);
      for (const secret of [first.accessToken, first.refreshToken, first.tokenId, f.endpointToken]) expect(stored).not.toContain(secret);

      // (d) Own alias: metadata only.
      const own = await resolve(a, RESOLVE_ID, alias);
      expect(own.value.error).toBeUndefined();
      expect(Object.keys(own.value.result!).sort()).toEqual(["agentId", "alias", "backendId", "createdAt"]);
      expect(own.value.result).toEqual({ alias, agentId: f.binding.agentId, backendId: "fixture-backend", createdAt: row.created_at });
      for (const hidden of ["fake-session-1-secondary-2", row.native_owner_generation as string, "native-session-new", created.sessionId]) expect(own.raw).not.toContain(hidden);

      // (e) A made-up alias and a malformed alias get one uniform refusal.
      const unknown = await resolve(a, '"unknown"', `acp_${randomUUID()}`);
      const malformed = await resolve(a, '"malformed"', "context-not-an-alias");
      expect(unknown.value.result).toBeUndefined();
      expect(Object.keys(unknown.value.error!).sort()).toEqual(["code", "message"]);
      expect(malformed.value.error).toEqual(unknown.value.error);
      expect(JSON.parse(early).error).toEqual(unknown.value.error);
      expect(JSON.parse(unknown.raw)).toEqual({ jsonrpc: "2.0", id: "unknown", error: unknown.value.error });
      await closed(a.ws);

      // (g) A different owner (a separate bearer family) on its own channel to the same session.
      // The native primary admits one live attachment, so wait for Core to release the first.
      const second = await f.issue();
      let b: Awaited<ReturnType<typeof f.connect>> | undefined;
      await vi.waitFor(async () => { b = await f.connect(second.accessToken); }, { timeout: 15_000, interval: 100 });
      const theirs = await create(b!, f.workspace);
      await vi.waitFor(() => expect(aliasNotices(b!.frames)).toHaveLength(1), { timeout: 15_000 });
      const theirAlias = JSON.parse(aliasNotices(b!.frames)[0]!).params.alias as string;
      expect(JSON.parse(aliasNotices(b!.frames)[0]!).params.sessionId).toBe(theirs.sessionId);
      expect(theirAlias).not.toBe(alias);
      // This channel can resolve its own owner's alias, so the refusal below is ownership.
      expect((await resolve(b!, '"theirs"', theirAlias)).value.result?.alias).toBe(theirAlias);
      const foreign = await resolve(b!, '"foreign"', alias);
      expect(foreign.value.result).toBeUndefined();
      expect(foreign.value.error).toEqual(unknown.value.error);
      expect(foreign.raw).not.toContain("fake-session-1-secondary-2");

      // (h) Still exactly one row for the first alias; one per owner in total.
      expect((await f.db.execute({ sql: "SELECT COUNT(*) AS n FROM gateway_acp_context_aliases WHERE alias=?", args: [alias] })).rows[0]!.n).toBe(1);
      expect((await f.db.execute("SELECT COUNT(*) AS n FROM gateway_acp_context_aliases")).rows[0]!.n).toBe(2);
      // (b) No server-only frame ever reached either client; (c) no second notice arrived.
      expect(internal([...a.frames, ...b!.frames])).toEqual([]);
      expect(aliasNotices(a.frames)).toHaveLength(1);
      expect(aliasNotices(b!.frames)).toHaveLength(1);
      expect(f.logs).toEqual([]);
    } finally { await f.close(); }
  }, 120_000);

  it("resolves an owner's alias on a fresh channel without session/new; foreign, narrowed and restarted-Core cases", async () => {
    const f = await fixture(true);
    // The native primary admits one live attachment, so each fresh channel waits for the last.
    const reconnect = async (credential: string) => {
      let client: Awaited<ReturnType<typeof f.connect>> | undefined;
      await vi.waitFor(async () => { client = await f.connect(credential); }, { timeout: 15_000, interval: 100 });
      return client!;
    };
    try {
      // Channel 1: owner A creates a context and learns its alias, then the channel closes.
      const owner = await f.issue();
      const one = await f.connect(owner.accessToken);
      await create(one, f.workspace);
      await vi.waitFor(() => expect(aliasNotices(one.frames)).toHaveLength(1), { timeout: 15_000 });
      const alias = JSON.parse(aliasNotices(one.frames)[0]!).params.alias as string;
      const [row] = (await f.db.execute("SELECT * FROM gateway_acp_context_aliases")).rows;
      const metadata = { alias, agentId: f.binding.agentId, backendId: "fixture-backend", createdAt: row!.created_at };
      await closed(one.ws);

      // Channel 2: a FRESH channel, same owner, same live Core and Bridge. No initialize, no
      // session/new: the backend id comes from the channel's own negotiated ACK.
      const two = await reconnect(owner.accessToken);
      const again = await resolve(two, RESOLVE_ID, alias);
      expect(again.value.result).toEqual(metadata);
      const unknown = await resolve(two, '"unknown"', `acp_${randomUUID()}`);
      expect(unknown.value.result).toBeUndefined();
      expect(two.frames).toEqual([again.raw, unknown.raw]);
      await closed(two.ws);

      // Owner B on a fresh channel creates with an explicit `"id":null` session/new, which is a
      // correlatable request, then gets the same uniform refusal as an unknown alias for A's.
      const other = await reconnect((await f.issue()).accessToken);
      const theirs = await create(other, f.workspace, undefined, "null");
      await vi.waitFor(() => expect(aliasNotices(other.frames)).toHaveLength(1), { timeout: 15_000 });
      const theirAlias = JSON.parse(aliasNotices(other.frames)[0]!).params as { sessionId: string; alias: string };
      expect(theirAlias.sessionId).toBe(theirs.sessionId);
      expect(other.frames.indexOf(aliasNotices(other.frames)[0]!)).toBeGreaterThan(other.frames.indexOf(theirs.response));
      expect((await resolve(other, '"theirs"', theirAlias.alias)).value.result?.alias).toBe(theirAlias.alias);
      const foreign = await resolve(other, '"foreign"', alias);
      expect(foreign.value.error).toEqual(unknown.value.error);
      expect(foreign.raw).not.toContain("fake-session-1-secondary");
      await closed(other.ws);

      // Owner A with a credential that still satisfies connect but lacks agent:attach, so it
      // cannot create. No product path narrows a bearer family's scopes (issue fixes them and
      // refresh copies them), so the proof narrows the family's stored token row directly.
      await f.db.execute({ sql: "UPDATE gateway_credentials SET scopes_json=? WHERE kind='bearer' AND json_extract(metadata_json, '$.family_id')=?", args: [JSON.stringify(["agent:configure", "agent:read", "message:send"]), owner.familyId] });
      const narrow = await reconnect(owner.accessToken);
      expect((await resolve(narrow, '"narrow"', alias)).value.result).toEqual(metadata);
      narrow.ws.send(newSession(f.workspace));
      await vi.waitFor(() => expect(narrow.ws.readyState).toBe(WebSocket.CLOSED), { timeout: 15_000 });
      expect(responseTo(narrow.frames, NEW_ID)).toBeUndefined();
      expect((await f.db.execute("SELECT COUNT(*) AS n FROM gateway_acp_context_aliases")).rows[0]!.n).toBe(2);

      // A restarted Core: new process, Bridge and native connection. The old binding is stale.
      await f.restart();
      const after = await reconnect(owner.accessToken);
      const stale = await resolve(after, '"stale"', alias);
      expect(stale.value.error).toEqual(unknown.value.error);
      await closed(after.ws);
      // Control: the restarted Core's own new context registers under a new incarnation.
      const fresh = await reconnect((await f.issue()).accessToken);
      await create(fresh, f.workspace);
      await vi.waitFor(() => expect(aliasNotices(fresh.frames)).toHaveLength(1), { timeout: 15_000 });
      const current = JSON.parse(aliasNotices(fresh.frames)[0]!).params.alias as string;
      expect((await resolve(fresh, '"current"', current)).value.result?.alias).toBe(current);
      const generations = (await f.db.execute("SELECT native_owner_generation AS g FROM gateway_acp_context_aliases")).rows.map(r => r.g);
      expect(generations).toHaveLength(3); expect(new Set(generations).size).toBe(2);
      expect(internal([...one.frames, ...two.frames, ...other.frames, ...narrow.frames, ...after.frames, ...fresh.frames])).toEqual([]);
      expect(f.logs).toEqual([]);
    } finally { await f.close(); }
  }, 180_000);

  it("never delivers a native agent's _nexus/context/ lookalikes, only the Gateway's own notice", async () => {
    const f = await fixture(true);
    try {
      const a = await f.connect((await f.issue()).accessToken);
      await create(a, f.workspace);
      await vi.waitFor(() => expect(aliasNotices(a.frames)).toHaveLength(1), { timeout: 15_000 });
      const genuine = aliasNotices(a.frames)[0]!;
      // On this prompt the fixture's native peer emits lookalikes of the Gateway-owned methods
      // (one with an escaped spelling), then an ordinary barrier notice, then its permission callback.
      a.ws.send('{"jsonrpc":"2.0","id":"prompt","method":"session/prompt","params":{"sessionId":"primary","prompt":[]}}');
      const permission = () => a.frames.find(raw => parseAcpWire(raw).method === "session/request_permission");
      await vi.waitFor(() => expect(permission()).toBeDefined(), { timeout: 15_000 });
      const barrier = a.frames.findIndex(raw => parseAcpWire(raw).method === "_fixture/after_lookalike");
      expect(barrier).toBeGreaterThan(a.frames.indexOf(genuine));
      a.ws.send(JSON.stringify({ jsonrpc: "2.0", id: JSON.parse(permission()!).id, result: { outcome: { outcome: "selected", optionId: "allow-once" } } }));
      await vi.waitFor(() => expect(responseTo(a.frames, '"prompt"')).toBeDefined(), { timeout: 15_000 });
      expect(JSON.parse(responseTo(a.frames, '"prompt"')!).result.stopReason).toBe("end_turn");
      // Only the genuine notice reached the client; no lookalike, decoded or escaped.
      expect(a.frames.filter(raw => parseAcpWire(raw).method?.startsWith("_nexus/context/"))).toEqual([genuine]);
      expect(a.frames.some(raw => raw.includes("acp_22222222") || raw.includes("acp_33333333"))).toBe(false);
      expect(f.logs).toEqual(Array(3).fill("acp_context_backend_reserved"));
    } finally { await f.close(); }
  }, 120_000);

  it("produces no alias and leaves resolve method-not-found when the flag is off", async () => {
    const f = await fixture(false);
    try {
      const a = await f.connect((await f.issue()).accessToken);
      const created = await create(a, f.workspace);
      expect(created.sessionId).toMatch(/^context-/);
      // Forwarded to Core like any other unoffered method; its reply is the barrier.
      const answer = await resolve(a, RESOLVE_ID, `acp_${randomUUID()}`);
      expect(answer.value.result).toBeUndefined();
      expect(answer.value.error?.code).toBe(-32601);
      expect(aliasNotices(a.frames)).toEqual([]);
      expect(internal(a.frames)).toEqual([]);
      // No alias component was initialised in the Gateway store.
      expect((await f.db.execute("SELECT name FROM sqlite_master WHERE name LIKE 'acp_context_%'")).rows).toEqual([]);
    } finally { await f.close(); }
  }, 120_000);

  it("fails the channel closed, flag on, when Core's driver cannot offer the seam", async () => {
    // A current Core whose driver has no harness id answers the unchanged ACK.
    const f = await fixture(true, { seam: false });
    try {
      await expect(f.connect((await f.issue()).accessToken)).rejects.toThrow("upgrade refused");
      expect((await f.db.execute("SELECT COUNT(*) AS n FROM gateway_acp_context_aliases")).rows[0]!.n).toBe(0);
    } finally { await f.close(); }
  }, 120_000);
});
