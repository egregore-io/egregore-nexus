// @vitest-environment node
import { afterEach, describe, expect, it, vi } from "vitest";
import { randomUUID } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { Client } from "@libsql/client";
import { createGatewayStore } from "../store/client";
import type { GatewayCallerIdentity } from "../api/http";
import { initializeAcpContextStore } from "./contextStore";
import { makeAcpSessionRegistry, type AcpNativeContextDescriptor } from "./sessionRegistry";
import type { AcpContextOwner } from "./contextOwner";
import { makeAcpContextWiring, type AcpContextChannelHost, type AcpContextWiringDeps } from "./contextWiring";
import { parseAcpWire } from "./wire";

const clients: Client[] = []; const directories: string[] = [];
afterEach(() => { for (const db of clients.splice(0)) db.close(); for (const d of directories.splice(0)) rmSync(d, { recursive: true, force: true }); });

const NC = "b_0123456789abcdef0123456789abcdef";
const SUCCESSOR = "b_fedcba9876543210fedcba9876543210";
const binding = { agentId: "agent", runtimeId: "runtime", sessionId: "session" };
const caller: GatewayCallerIdentity = { name: "owner", project: "default", credentialFacet: "machine", tokenId: "token", principalId: "owner" };
const OWNER: AcpContextOwner = { namespace: "human", id: `h_${"1".repeat(24)}`, project: "default" };
const FAKE_INSTANCE = "aci_11111111-1111-4111-8111-111111111111";

async function store() {
  const dir = mkdtempSync(join(tmpdir(), "nexus-acp-wiring-")); directories.push(dir);
  const db = await createGatewayStore({ url: `file:${join(dir, "gateway.db")}` }); clients.push(db);
  return { db, storeInstanceId: await initializeAcpContextStore(db) };
}
const rows = async (db: Client) => (await db.execute("SELECT * FROM gateway_acp_context_aliases ORDER BY created_at, alias")).rows;

function host(nativeConnection = NC, backendId = "claude") {
  const abort = new AbortController(); const emitted: { raw: string; optional: boolean }[] = [];
  const control = { denied: false };
  const value: AcpContextChannelHost = {
    request: new Request("http://localhost/acp"), authority: { caller, binding }, nativeConnection, backendId, signal: abort.signal,
    validate: vi.fn(async () => { if (control.denied) throw new Error("authority changed"); }),
    emit: vi.fn(async (raw: string, optional: boolean) => { emitted.push({ raw, optional }); }),
  };
  return { value, emitted, abort, control };
}
function deps(db: Client, storeInstanceId: string, makeRegistry?: AcpContextWiringDeps["makeRegistry"]) {
  const control = {
    owner: OWNER, ownerRuntime: "runtime", runtime: "runtime", calls: 0,
    connection: ((_call: number) => NC) as (call: number) => string | null | undefined,
    afterState: (_call: number) => {},
  };
  const logs: string[] = [];
  const value: AcpContextWiringDeps = {
    db, storeInstanceId,
    resolveOwner: vi.fn(async (_request: Request, target: typeof binding) => ({ owner: control.owner, binding: { ...target, runtimeId: control.ownerRuntime } })),
    state: vi.fn(async () => {
      const call = ++control.calls; const connection = control.connection(call); control.afterState(call);
      return { version: 1, binding: { agentId: "agent", runtimeId: control.runtime, sessionId: "session" }, backend: "acp", revision: 0,
        initialize: null, session: null, methods: [], ...(connection === undefined ? {} : { nativeConnection: connection }) };
    }),
    log: code => { logs.push(code); }, ...(makeRegistry ? { makeRegistry } : {}),
  };
  return { value, control, logs };
}
/** Counting registry with an optional held database; never a native operation. */
function heldRegistry(held = false) {
  let release!: () => void; const gate = held ? new Promise<void>(resolve => { release = resolve; }) : Promise.resolve();
  const register = vi.fn(async (_descriptor: AcpNativeContextDescriptor) => { await gate; return `acp_${randomUUID()}`; });
  const make = (() => Object.freeze({ register, resolve: vi.fn(async () => { throw new Error("unused"); }) })) as unknown as typeof makeAcpSessionRegistry;
  return { register, make, release: () => release?.() };
}
/** Counting wrapper over the real slice-1 repository. */
function countedRegistry() {
  const calls = { register: 0 };
  const make = ((registryDeps: Parameters<typeof makeAcpSessionRegistry>[0]) => {
    const registry = makeAcpSessionRegistry(registryDeps);
    return Object.freeze({ register: (d: AcpNativeContextDescriptor) => { calls.register++; return registry.register(d); }, resolve: registry.resolve });
  }) as typeof makeAcpSessionRegistry;
  return { calls, make };
}

const newSession = (id = "7", method = "session/new") => parseAcpWire(`{"jsonrpc":"2.0","id":${id},"method":"${method}","params":{"cwd":"/w","mcpServers":[]}}`);
const ok = (id = "7", sessionId = "context-1") => parseAcpWire(`{"jsonrpc":"2.0","id":${id},"result":{"sessionId":${JSON.stringify(sessionId)},"modes":null}}`);
function descriptor(fields: Record<string, unknown> = {}, responseId = "7", envelope = "") {
  const params = JSON.stringify({ version: 1, publicSessionId: "context-1", nativeContextId: "native-root", nativeConnection: NC, backendId: "claude", provenance: "native-session-new", ...fields });
  return parseAcpWire(`{"jsonrpc":"2.0",${envelope}"method":"_nexus/internal/context_descriptor","params":${params.slice(0, -1)},"responseId":${responseId}}}`);
}
type Context = ReturnType<ReturnType<typeof makeAcpContextWiring>["attach"]>;
function create(context: Context, id = "7", fields: Record<string, unknown> = {}) {
  context.request(newSession(id)); context.descriptor(descriptor(fields, id));
  const arm = context.response(ok(id, String(fields.publicSessionId ?? "context-1"))); arm?.(); return arm;
}
const settle = () => new Promise(resolve => setTimeout(resolve, 10));

describe("trusted ACP context registration", () => {
  it("registers only a descriptor correlated to its successful session/new response, then discloses one alias", async () => {
    const { db, storeInstanceId } = await store(); const h = host(); const d = deps(db, storeInstanceId);
    const context = makeAcpContextWiring(d.value).attach(h.value);
    context.request(newSession("9007199254740993")); context.descriptor(descriptor({}, "9007199254740993"));
    const arm = context.response(ok("9007199254740993"));
    expect(arm).toBeTypeOf("function"); expect(await rows(db)).toEqual([]); expect(h.emitted).toEqual([]);
    arm!();
    await vi.waitFor(() => expect(h.emitted).toHaveLength(1));
    const [row] = await rows(db);
    expect(row).toMatchObject({ agent_id: "agent", backend_id: "claude", runtime_id: "runtime", session_id: "session", native_owner_generation: NC, native_context_id: "native-root", provenance: "native-session-new" });
    expect(h.emitted).toEqual([{ raw: JSON.stringify({ jsonrpc: "2.0", method: "_nexus/context/alias", params: { sessionId: "context-1", alias: row!.alias } }), optional: true }]);
    expect(h.value.validate).toHaveBeenCalledWith("create");
    expect(d.control.calls).toBe(4); // every repository check rereads the exact live connection
    await context.close();
  });

  it.each([
    ["1", '"1"'], ['"1"', "1"], ["1", "1.0"], ["1.0", "1"], ["1", "1e0"], ["9007199254740993", "9007199254740992"], ["-0", "0"],
    // An explicit null id is its own exact lexeme, distinct from the string "null".
    ["null", '"null"'], ['"null"', "null"],
  ])("never correlates request id %s with descriptor responseId %s", async (requestId, responseId) => {
    const registry = heldRegistry(); const h = host(); const d = deps({} as Client, FAKE_INSTANCE, registry.make);
    const context = makeAcpContextWiring(d.value).attach(h.value);
    context.request(newSession(requestId)); context.descriptor(descriptor({}, responseId)); context.response(ok(requestId))?.();
    await settle(); expect(registry.register).not.toHaveBeenCalled(); expect(h.emitted).toEqual([]);
    await context.close();
  });

  // An explicit `"id":null` session/new is a request, correlated like any other exact id.
  it.each(["9007199254740993", "1e0", "-0", '"abc"', '""', "1.00", "null"])("correlates the exact preserved lexeme %s", async id => {
    const registry = heldRegistry(); const h = host(); const d = deps({} as Client, FAKE_INSTANCE, registry.make);
    const context = makeAcpContextWiring(d.value).attach(h.value);
    create(context, id); await vi.waitFor(() => expect(h.emitted).toHaveLength(1));
    expect(registry.register).toHaveBeenCalledOnce(); await context.close();
  });

  it("never tracks a session/new without an id member, nor matches a descriptor without a responseId", async () => {
    const registry = heldRegistry(); const h = host(); const d = deps({} as Client, FAKE_INSTANCE, registry.make);
    const context = makeAcpContextWiring(d.value).attach(h.value);
    // A notification has no id at all: never tracked, so even a null responseId cannot match it.
    context.request(parseAcpWire('{"jsonrpc":"2.0","method":"session/new","params":{"cwd":"/w","mcpServers":[]}}'));
    context.descriptor(descriptor({}, "null"));
    expect(context.response(ok("null"))).toBeUndefined();
    // A descriptor lacking responseId never correlates, even to an outstanding null-id request.
    context.request(newSession("null"));
    context.descriptor(parseAcpWire('{"jsonrpc":"2.0","method":"_nexus/internal/context_descriptor","params":' + JSON.stringify({ version: 1, publicSessionId: "context-1",
      nativeContextId: "native-root", nativeConnection: NC, backendId: "claude", provenance: "native-session-new" }) + "}"));
    context.response(ok("null"))?.();
    await settle(); expect(registry.register).not.toHaveBeenCalled(); expect(h.emitted).toEqual([]);
    expect(d.logs).toEqual(["acp_context_descriptor_unmatched", "acp_context_descriptor_unmatched"]);
    await context.close();
  });

  const negatives: Record<string, (context: Context) => void> = {
    "duplicate descriptor": c => { c.request(newSession()); c.descriptor(descriptor()); c.descriptor(descriptor()); c.response(ok())?.(); },
    "invalid then valid descriptor": c => { c.request(newSession()); c.descriptor(descriptor({ provenance: "other" })); c.descriptor(descriptor()); c.response(ok())?.(); },
    "late descriptor": c => { c.request(newSession()); c.response(ok())?.(); c.descriptor(descriptor()); },
    "unexpected descriptor": c => { c.descriptor(descriptor()); c.response(ok())?.(); },
    "non-session/new request": c => { c.request(newSession("7", "session/prompt")); c.descriptor(descriptor()); c.response(ok())?.(); },
    "error response": c => { c.request(newSession()); c.descriptor(descriptor()); c.response(parseAcpWire('{"jsonrpc":"2.0","id":7,"error":{"code":-32603,"message":"x"}}'))?.(); },
    "mismatched public session": c => { c.request(newSession()); c.descriptor(descriptor()); c.response(ok("7", "context-2"))?.(); },
    "non-string result session": c => { c.request(newSession()); c.descriptor(descriptor()); c.response(parseAcpWire('{"jsonrpc":"2.0","id":7,"result":{"sessionId":1}}'))?.(); },
    "non-context public session": c => { c.request(newSession()); c.descriptor(descriptor({ publicSessionId: "primary" })); c.response(ok("7", "primary"))?.(); },
    "bare context prefix": c => { c.request(newSession()); c.descriptor(descriptor({ publicSessionId: "context-" })); c.response(ok("7", "context-"))?.(); },
    "foreign native connection": c => { c.request(newSession()); c.descriptor(descriptor({ nativeConnection: SUCCESSOR })); c.response(ok())?.(); },
    "foreign backend": c => { c.request(newSession()); c.descriptor(descriptor({ backendId: "codex" })); c.response(ok())?.(); },
    "foreign provenance": c => { c.request(newSession()); c.descriptor(descriptor({ provenance: "projected" })); c.response(ok())?.(); },
    "future version": c => { c.request(newSession()); c.descriptor(descriptor({ version: 2 })); c.response(ok())?.(); },
    "unknown field": c => { c.request(newSession()); c.descriptor(descriptor({ prompt: "secret" })); c.response(ok())?.(); },
    "missing field": c => { c.request(newSession()); c.descriptor(descriptor({ backendId: undefined })); c.response(ok())?.(); },
    "non-string locator": c => { c.request(newSession()); c.descriptor(descriptor({ nativeContextId: 7 })); c.response(ok())?.(); },
    "control character": c => { c.request(newSession()); c.descriptor(descriptor({ backendId: "cla\nude" })); c.response(ok())?.(); },
    "oversized locator": c => { c.request(newSession()); c.descriptor(descriptor({ nativeContextId: "x".repeat(1025) })); c.response(ok())?.(); },
    "oversized frame": c => { const id = JSON.stringify("i".repeat(9000)); c.request(newSession(id)); c.descriptor(descriptor({}, id)); c.response(ok(id))?.(); },
    "descriptor as request": c => { c.request(newSession()); c.descriptor(descriptor({}, "7", '"id":"x",')); c.response(ok())?.(); },
    "other internal method": c => { c.request(newSession()); c.descriptor(parseAcpWire('{"jsonrpc":"2.0","method":"_nexus/internal/other","params":{"responseId":7}}')); c.response(ok())?.(); },
  };
  it.each(Object.keys(negatives))("drops a %s with zero registry calls", async name => {
    const registry = heldRegistry(); const h = host(); const d = deps({} as Client, FAKE_INSTANCE, registry.make);
    const context = makeAcpContextWiring(d.value).attach(h.value);
    negatives[name]!(context);
    await settle(); expect(registry.register).not.toHaveBeenCalled(); expect(h.emitted).toEqual([]);
    expect(d.logs.length).toBeGreaterThan(0); expect(d.logs.join()).not.toMatch(/native-root|secret|claude/);
    await context.close();
  });

  it.each(["registry", "authority", "store"])("sends nothing and never retries after %s failure", async failure => {
    const { db, storeInstanceId } = await store(); const h = host(); const counted = countedRegistry();
    const d = deps(db, storeInstanceId, counted.make);
    if (failure === "registry") await db.execute("CREATE TRIGGER reject_context BEFORE INSERT ON gateway_acp_context_aliases BEGIN SELECT RAISE(ABORT,'private native-root'); END");
    if (failure === "authority") d.control.afterState = call => { if (call === 2) h.control.denied = true; };
    if (failure === "store") await db.execute("DROP INDEX idx_gateway_acp_context_native_identity");
    const context = makeAcpContextWiring(d.value).attach(h.value);
    create(context);
    await vi.waitFor(() => expect(d.logs).toContain("acp_context_registration_failed"));
    await settle(); expect(counted.calls.register).toBe(1); expect(h.emitted).toEqual([]);
    // Authority lost after the prewrite check: committed metadata may remain undisclosed.
    expect(await rows(db)).toHaveLength(failure === "authority" ? 1 : 0);
    await context.close();
  });

  it.each([
    ["absent connection", (d: ReturnType<typeof deps>) => { d.control.connection = () => undefined; }],
    ["null connection", (d: ReturnType<typeof deps>) => { d.control.connection = () => null; }],
    ["successor connection", (d: ReturnType<typeof deps>) => { d.control.connection = () => SUCCESSOR; }],
    ["successor runtime", (d: ReturnType<typeof deps>) => { d.control.runtime = "successor"; }],
    ["owner binding moved", (d: ReturnType<typeof deps>) => { d.control.ownerRuntime = "successor"; }],
  ])("refuses registration before the write when the current-connection proof fails: %s", async (_name, mutate) => {
    const { db, storeInstanceId } = await store(); const h = host(); const d = deps(db, storeInstanceId); mutate(d);
    const context = makeAcpContextWiring(d.value).attach(h.value);
    create(context);
    await vi.waitFor(() => expect(d.logs).toContain("acp_context_registration_failed"));
    expect(h.emitted).toEqual([]); expect(await rows(db)).toEqual([]); await context.close();
  });

  it("discloses nothing when the bridge is replaced between prewrite and predisclosure; the successor gets its own row", async () => {
    const { db, storeInstanceId } = await store(); const first = host(); const d = deps(db, storeInstanceId);
    d.control.connection = call => call <= 2 ? NC : SUCCESSOR;
    const wiring = makeAcpContextWiring(d.value); const old = wiring.attach(first.value);
    create(old);
    await vi.waitFor(() => expect(d.logs).toContain("acp_context_registration_failed"));
    expect(first.emitted).toEqual([]);
    const retained = await rows(db); expect(retained).toMatchObject([{ native_owner_generation: NC, native_context_id: "native-root" }]);
    // Never substitute: the successor's own descriptor for the SAME native id is a new row.
    d.control.connection = () => SUCCESSOR; const next = host(SUCCESSOR); const successor = wiring.attach(next.value);
    create(successor, "8", { nativeConnection: SUCCESSOR });
    await vi.waitFor(() => expect(next.emitted).toHaveLength(1));
    const all = await rows(db); expect(all).toHaveLength(2);
    expect(all.map(row => row.native_owner_generation).sort()).toEqual([NC, SUCCESSOR].sort());
    expect(JSON.parse(next.emitted[0]!.raw).params.alias).not.toBe(retained[0]!.alias);
    await old.close(); await successor.close();
  });

  it("bounds registration under a held database with many fast completions", async () => {
    const registry = heldRegistry(true); const h = host(); const d = deps({} as Client, FAKE_INSTANCE, registry.make);
    const context = makeAcpContextWiring(d.value).attach(h.value);
    for (let id = 1; id <= 20; id++) expect(create(context, String(id), { publicSessionId: `context-${id}` })).toBeTypeOf(id <= 10 ? "function" : "undefined");
    await settle(); expect(registry.register).toHaveBeenCalledTimes(2);
    expect(d.logs.filter(code => code === "acp_context_registrar_capacity")).toHaveLength(10);
    registry.release();
    await vi.waitFor(() => expect(h.emitted).toHaveLength(10)); expect(registry.register).toHaveBeenCalledTimes(10);
    // Capacity returns once tasks complete.
    create(context, "21", { publicSessionId: "context-21" }); await vi.waitFor(() => expect(h.emitted).toHaveLength(11));
    await context.close();
  });

  it("charges retained descriptor bytes, including running work, against a 64 KiB budget", async () => {
    const registry = heldRegistry(true); const h = host(); const d = deps({} as Client, FAKE_INSTANCE, registry.make);
    const context = makeAcpContextWiring(d.value).attach(h.value);
    for (let n = 1; n <= 20; n++) create(context, JSON.stringify(`${n}`.padEnd(7600, "i")), { publicSessionId: `context-${n}` });
    await settle(); expect(registry.register).toHaveBeenCalledTimes(2);
    expect(d.logs.filter(code => code === "acp_context_registrar_capacity")).toHaveLength(12);
    registry.release(); await vi.waitFor(() => expect(h.emitted).toHaveLength(8)); expect(registry.register).toHaveBeenCalledTimes(8);
    await context.close();
  });

  it("discards a descriptor whose backend differs from the channel ACK's, with a safe code", async () => {
    const registry = heldRegistry(); const h = host(NC, "claude"); const d = deps({} as Client, FAKE_INSTANCE, registry.make);
    const context = makeAcpContextWiring(d.value).attach(h.value);
    context.request(newSession()); context.descriptor(descriptor({ backendId: "codex" }));
    expect(context.response(ok())).toBeUndefined();
    await settle(); expect(registry.register).not.toHaveBeenCalled(); expect(h.emitted).toEqual([]);
    expect(d.logs).toEqual(["acp_context_backend_mismatch"]);
    // The ACK's own backend still registers on the next creation.
    create(context, "8"); await vi.waitFor(() => expect(h.emitted).toHaveLength(1));
    expect(registry.register).toHaveBeenCalledWith(expect.objectContaining({ backendId: "claude" }));
    await context.close();
  });

  it("close retires queued work, joins running work and sends nothing afterwards", async () => {
    const registry = heldRegistry(true); const h = host(); const d = deps({} as Client, FAKE_INSTANCE, registry.make);
    const context = makeAcpContextWiring(d.value).attach(h.value);
    for (let id = 1; id <= 4; id++) create(context, String(id), { publicSessionId: `context-${id}` });
    context.request(newSession("5")); context.descriptor(descriptor({ publicSessionId: "context-5" }, "5"));
    await settle(); expect(registry.register).toHaveBeenCalledTimes(2);
    let joined = false; const closing = context.close().then(() => { joined = true; });
    await settle(); expect(joined).toBe(false);
    registry.release(); await closing;
    expect(registry.register).toHaveBeenCalledTimes(2); expect(h.emitted).toEqual([]);
    create(context, "6"); const settled = vi.fn(); context.resolve(parseAcpWire('{"jsonrpc":"2.0","id":1,"method":"_nexus/context/resolve","params":{"alias":"acp_x"}}'), settled);
    await settle(); expect(settled).toHaveBeenCalledOnce(); expect(registry.register).toHaveBeenCalledTimes(2); expect(h.emitted).toEqual([]);
  });
});

describe("Gateway-local ACP context alias resolution", () => {
  const resolve = (alias: unknown, id = '"r"', extra = "") => parseAcpWire(`{"jsonrpc":"2.0","id":${id},"method":"_nexus/context/resolve","params":{"alias":${JSON.stringify(alias)}${extra}}}`);
  async function resolved(context: Context, h: ReturnType<typeof host>, frame: ReturnType<typeof resolve>) {
    const before = h.emitted.length; const settled = vi.fn(); context.resolve(frame, settled);
    await vi.waitFor(() => expect(settled).toHaveBeenCalledOnce());
    expect(h.emitted).toHaveLength(before + 1); return h.emitted.at(-1)!;
  }
  async function registered() {
    const { db, storeInstanceId } = await store(); const h = host(); const d = deps(db, storeInstanceId);
    const wiring = makeAcpContextWiring(d.value); const context = wiring.attach(h.value);
    create(context); await vi.waitFor(() => expect(h.emitted).toHaveLength(1));
    return { db, storeInstanceId, h, d, wiring, context, alias: JSON.parse(h.emitted[0]!.raw).params.alias as string };
  }

  it("returns metadata only for an own current alias, preserving the request id lexeme", async () => {
    const f = await registered();
    const reply = await resolved(f.context, f.h, resolve(f.alias, "1e0"));
    expect(reply.optional).toBe(false);
    const [row] = await rows(f.db);
    expect(reply.raw).toBe(`{"jsonrpc":"2.0","id":1e0,"result":${JSON.stringify({ alias: f.alias, agentId: "agent", backendId: "claude", createdAt: row!.created_at })}}`);
    expect(reply.raw).not.toMatch(/native-root|native-session-new|b_0123/);
    expect(f.h.value.validate).toHaveBeenCalledWith("read");
    await f.context.close();
  });

  it("answers unknown, foreign, stale, uncaptured and malformed lookups with one identical safe refusal", async () => {
    const f = await registered();
    const refusal = '{"jsonrpc":"2.0","id":"r","error":{"code":-32003,"message":"ACP context alias unavailable"}}';
    expect((await resolved(f.context, f.h, resolve("acp_11111111-1111-4111-8111-111111111111"))).raw).toBe(refusal);
    expect((await resolved(f.context, f.h, resolve(7))).raw).toBe(refusal);
    expect((await resolved(f.context, f.h, resolve(f.alias, '"r"', ',"x":1'))).raw).toBe(refusal);
    f.d.control.owner = { ...OWNER, id: `h_${"2".repeat(24)}` };
    expect((await resolved(f.context, f.h, resolve(f.alias))).raw).toBe(refusal);
    f.d.control.owner = OWNER;
    // Stale: a fresh successor channel, its ACK naming the successor connection, cannot resolve the old binding.
    f.d.control.connection = () => SUCCESSOR; const next = host(SUCCESSOR); const successor = f.wiring.attach(next.value);
    expect((await resolved(successor, next, resolve(f.alias))).raw).toBe(refusal); // before any creation of its own
    create(successor, "8", { nativeConnection: SUCCESSOR, nativeContextId: "other-root" }); await vi.waitFor(() => expect(next.emitted).toHaveLength(2));
    expect((await resolved(successor, next, resolve(f.alias))).raw).toBe(refusal);
    // The original channel's bridge is gone too: same refusal, never the successor's binding.
    expect((await resolved(f.context, f.h, resolve(f.alias))).raw).toBe(refusal);
    await f.context.close(); await successor.close();
  });

  it("resolves an own current alias on a fresh channel that never sent session/new", async () => {
    const f = await registered(); await f.context.close();
    const fresh = host(); const context = f.wiring.attach(fresh.value);
    const reply = await resolved(context, fresh, resolve(f.alias, "2"));
    const [row] = await rows(f.db);
    expect(reply.raw).toBe(`{"jsonrpc":"2.0","id":2,"result":${JSON.stringify({ alias: f.alias, agentId: "agent", backendId: "claude", createdAt: row!.created_at })}}`);
    expect(fresh.value.validate).toHaveBeenCalledWith("read"); expect(fresh.value.validate).not.toHaveBeenCalledWith("create");
    await context.close();
  });

  it("refuses identically on a fresh channel across a restarted Core or a different backend", async () => {
    const f = await registered(); await f.context.close();
    const refusal = '{"jsonrpc":"2.0","id":"r","error":{"code":-32003,"message":"ACP context alias unavailable"}}';
    const cases: [string, string, string][] = [
      // [ACK connection, live agent.acp.state connection, ACK backend]
      [SUCCESSOR, SUCCESSOR, "claude"], // a restarted Core: new Bridge, new incarnation
      [NC, SUCCESSOR, "claude"], // the ACK's cached connection is no longer the live one
      [NC, NC, "codex"], // another backend's binding
    ];
    for (const [ack, live, backend] of cases) {
      f.d.control.connection = () => live; const fresh = host(ack, backend); const context = f.wiring.attach(fresh.value);
      expect((await resolved(context, fresh, resolve(f.alias))).raw).toBe(refusal);
      await context.close();
    }
    f.d.control.connection = () => NC; const current = host(); const context = f.wiring.attach(current.value);
    expect(JSON.parse((await resolved(context, current, resolve(f.alias))).raw).result.alias).toBe(f.alias);
    await context.close();
  });

  it("never answers a resolve notification", async () => {
    const f = await registered(); const settled = vi.fn();
    f.context.resolve(parseAcpWire(`{"jsonrpc":"2.0","method":"_nexus/context/resolve","params":{"alias":"${f.alias}"}}`), settled);
    await settle(); expect(settled).toHaveBeenCalledOnce(); expect(f.h.emitted).toHaveLength(1); await f.context.close();
  });
});
