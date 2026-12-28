// @vitest-environment node
import { createClient } from "@libsql/client";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";

import { canonicalExactSessionBinding } from "../read/canonical";
import { HotCacheStore } from "../recording/hotCacheSqlite";
import { migrateGatewayStore } from "../store/migrations";
import { applyDurableHooksTestSchema } from "./test-fixtures/durableHooksSchema";
import { seedTestIdentity, seedTestRuntime } from "../store/tests/durableTestSchema";
import { GatewayHotCacheCursorRepo } from "../store/repos/hotCacheCursors";
import { GatewayHookVerdictRepo } from "../store/repos/hookVerdicts";
import { SessionFanoutHub, encodeCursor, type SessionFanoutFrame } from "../stream/sessionFanout";
import { OutOfProcessBlockingHookRunner } from "./blockingOutboundGate";
import { configureGatewayOutboundGate, resolveGatewayOutboundHooks } from "./outboundConfig";
import { createGatewayHookService, startGatewayOutboundFanout } from "./service";

const policy = (overrides: Record<string, unknown> = {}) => ({ hooks: [{
  id: "operator-dlp", command: process.execPath, args: ["-e", "process.exit(1)"],
  timeoutMs: 1_000, acl: { agents: ["a_real"], eventKinds: ["text"] }, ...overrides,
}] });
const envFor = (value = policy()) => ({ NEXUS_OUTBOUND_HOOKS: JSON.stringify(value) });
const textFrame = (id: number, data: unknown = { text: "private" }): SessionFanoutFrame => ({
  lane: "agent", epoch: "daemon-boot", id, cursor: encodeCursor("daemon-boot", id),
  event: { type: "agent.update", sessionId: "s_real", kind: "text", data },
});

async function canonicalDb() {
  const db = createClient({ url: ":memory:" });
  await migrateGatewayStore(db);
  await applyDurableHooksTestSchema(db);
  await seedTestIdentity(db, { agentId: "a_real", name: "real", role: "agent", tier: "agent" });
  await seedTestRuntime(db, {
    runtimeId: "runtime-alias", agentId: "a_real", sessionId: "s_real",
    harness: "codex", mode: "pty", backend: "native", status: "online",
  });
  return db;
}

afterEach(() => vi.restoreAllMocks());

describe("operator outbound-hook configuration", () => {
  it("opts in only with an explicit complete config and constructs the isolated production runner", () => {
    expect(resolveGatewayOutboundHooks({})).toBeUndefined();
    const hooks = resolveGatewayOutboundHooks(envFor());
    expect(hooks).toHaveLength(1);
    expect(hooks![0]!.handler).toBeInstanceOf(OutOfProcessBlockingHookRunner);
    expect(hooks![0]).toMatchObject({ id: "operator-dlp", timeoutMs: 1_000, acl: { agents: ["a_real"], eventKinds: ["text"] } });
    expect(hooks![0]!.onTimeout).toBeUndefined();
    expect(resolveGatewayOutboundHooks(envFor(policy({ onTimeout: "allow" })))![0]!.onTimeout).toBe("allow");
  });

  it.each(["", "not-json", "{}", '{"hooks":[]}', '{"hooks":[],"unknown":true}'])("refuses configured invalid policy %j without exposing input", (value) => {
    expect(() => resolveGatewayOutboundHooks({ NEXUS_OUTBOUND_HOOKS: value })).toThrow("outbound_hooks_configuration_invalid");
  });

  it.each([
    { command: "node" }, { timeoutMs: 0 }, { timeoutMs: 30_001 }, { timeoutMs: "100" },
    { onTimeout: "ignore" }, { acl: { agents: "*" } }, { acl: { agents: "*", eventKinds: "*", unexpected: true } },
    { args: [1] }, { passEnv: ["BAD=KEY"] }, { env: { TOKEN: 3 } }, { enabled: false },
  ])("rejects ambiguous or malformed registration %j", (override) => {
    expect(() => resolveGatewayOutboundHooks(envFor(policy(override)))).toThrow("outbound_hooks_configuration_invalid");
  });

  it("resolves exact canonical session ownership and rejects missing, alias and ambiguous bindings", async () => {
    const db = await canonicalDb();
    try {
      await expect(canonicalExactSessionBinding(db, "s_real")).resolves.toEqual({ agentId: "a_real", sessionId: "s_real" });
      await expect(canonicalExactSessionBinding(db, "runtime-alias")).rejects.toThrow("binding_unavailable");
      await expect(canonicalExactSessionBinding(db, "real")).rejects.toThrow("binding_unavailable");
      await expect(canonicalExactSessionBinding(db, "missing")).rejects.toThrow("binding_unavailable");
      await seedTestIdentity(db, { agentId: "a_other", name: "other", role: "agent", tier: "agent" });
      await seedTestRuntime(db, {
        runtimeId: "other-runtime", agentId: "a_other", sessionId: "s_real",
        harness: "codex", mode: "pty", backend: "native", status: "online", updatedAt: 2,
      });
      await expect(canonicalExactSessionBinding(db, "s_real")).rejects.toThrow("binding_unavailable");
    } finally { db.close(); }
  });

  it("uses the production service's exact durable verdict repo for ordinary and forged-agent text", async () => {
    const db = await canonicalDb();
    const root = await mkdtemp(join(tmpdir(), "outbound-production-"));
    const store = new HotCacheStore({ inMemory: true, cursorStore: new GatewayHotCacheCursorRepo(db) });
    let emit!: (frame: SessionFanoutFrame) => void;
    const fanout = new SessionFanoutHub((_session, handlers) => {
      emit = handlers.onFrame;
      return { ready: Promise.resolve(), close() {} };
    });
    const evaluate = vi.spyOn(OutOfProcessBlockingHookRunner.prototype, "evaluate").mockResolvedValue({ verdict: "block", reason: "policy_denied" });
    const service = await createGatewayHookService({ db, nexusHome: root, hotCache: store });
    const frames: SessionFanoutFrame[] = [];
    try {
      expect(service.verdictStore).toBeInstanceOf(GatewayHookVerdictRepo);
      const record = vi.spyOn(service.verdictStore!, "recordVerdict");
      await startGatewayOutboundFanout(service, store, { db, fanout, env: envFor() });
      // Both bootstraps may call after startProcessHookService; registration is idempotent.
      await startGatewayOutboundFanout(service, store, { db, fanout, env: envFor() });
      expect(store.consumerHealth("outbound-blocking-gate")?.blocking).toBe(true);
      const sub = fanout.subscribe("s_real", { view: "nexus", onFrame(frame) { frames.push(frame); } });
      await sub.ready;
      emit(textFrame(1));
      emit(textFrame(2, { text: "private", agentId: "a_bypass" }));
      // Raw landing is synchronous; no gateway.db lookup or hook wait on intake.
      expect(store.readAfter({ afterSeq: 0, limit: 10 })).toHaveLength(2);
      await fanout.drainOutboundGate();
      expect(evaluate).toHaveBeenCalledTimes(2);
      expect(evaluate.mock.calls.map(([request]) => request.agentId)).toEqual(["a_real", "a_real"]);
      expect(record).toHaveBeenCalledTimes(2);
      const audit = await service.audit(10, false);
      expect(audit.verdicts).toHaveLength(2);
      expect(frames.map(frame => frame.lane === "agent" ? (frame.event as { kind: string }).kind : frame.lane)).toEqual(["hook_blocked", "hook_blocked"]);
      expect(JSON.stringify(frames)).not.toContain("private");
      sub.close();
    } finally {
      await service.close();
      await store.close(); db.close();
      await rm(root, { recursive: true, force: true });
    }
  });

  it("rejects an unknown session before opening its upstream, independently of a healthy session", async () => {
    const db = await canonicalDb();
    const store = new HotCacheStore({ inMemory: true });
    const upstream = vi.fn(() => ({ ready: Promise.resolve(), close() {} }));
    const fanout = new SessionFanoutHub(upstream);
    const repo = new GatewayHookVerdictRepo(db);
    try {
      await configureGatewayOutboundGate({ db, store, fanout, verdictStore: repo, env: envFor() });
      const unknown = fanout.subscribe("missing", { view: "nexus", onFrame() {} });
      await expect(unknown.ready).rejects.toThrow("binding_unavailable");
      expect(upstream).not.toHaveBeenCalled();
      const healthy = fanout.subscribe("s_real", { view: "nexus", onFrame() {} });
      await healthy.ready;
      expect(upstream).toHaveBeenCalledTimes(1);
      unknown.close(); healthy.close();
    } finally { await fanout.detachOutboundGate(); await store.close(); db.close(); }
  });

  it("closes promptly with failed durable audit and retains its unacknowledged pruning floor", async () => {
    const db = await canonicalDb();
    const root = await mkdtemp(join(tmpdir(), "outbound-close-"));
    const cursors = new GatewayHotCacheCursorRepo(db);
    const store = new HotCacheStore({ inMemory: true, cursorStore: cursors });
    let emit!: (frame: SessionFanoutFrame) => void;
    const fanout = new SessionFanoutHub((_session, handlers) => {
      emit = handlers.onFrame;
      return { ready: Promise.resolve(), close() {} };
    });
    const repo = new GatewayHookVerdictRepo(db);
    const failedWrite = vi.spyOn(repo, "recordVerdict").mockRejectedValue(new Error("storage unavailable"));
    vi.spyOn(OutOfProcessBlockingHookRunner.prototype, "evaluate").mockResolvedValue({ verdict: "allow" });
    const service = await createGatewayHookService({ db, nexusHome: root, hotCache: store, verdictStore: repo });
    try {
      await startGatewayOutboundFanout(service, store, { db, fanout, env: envFor() });
      const delivered = vi.fn();
      const sub = fanout.subscribe("s_real", { view: "nexus", onFrame: delivered });
      await sub.ready; emit(textFrame(1));
      await vi.waitFor(() => expect(failedWrite).toHaveBeenCalled());
      await service.close();
      expect(delivered).not.toHaveBeenCalled();
      expect((await cursors.getCursor("outbound-blocking-gate"))?.lastSeq ?? 0).toBe(0);
      expect(fanout.outboundGateStatus()?.pendingEvents).toBe(1);
      sub.close();
    } finally {
      await service.close().catch(() => undefined);
      await store.close(); db.close(); await rm(root, { recursive: true, force: true });
    }
  });

  it("keeps malformed configured startup fail-closed on existing intake", async () => {
    const db = await canonicalDb();
    const store = new HotCacheStore({ inMemory: true });
    let emit!: (frame: SessionFanoutFrame) => void;
    const fanout = new SessionFanoutHub((_session, handlers) => {
      emit = handlers.onFrame; return { ready: Promise.resolve(), close() {} };
    });
    const deliver = vi.fn(); const onError = vi.fn();
    const sub = fanout.subscribe("s_real", { view: "nexus", onFrame: deliver, onError });
    await sub.ready;
    try {
      await expect(configureGatewayOutboundGate({ db, store, fanout, verdictStore: new GatewayHookVerdictRepo(db), env: { NEXUS_OUTBOUND_HOOKS: "secret123" } })).rejects.toThrow("configuration_invalid");
      emit(textFrame(1));
      expect(deliver).not.toHaveBeenCalled(); expect(onError).toHaveBeenCalled();
    } finally { sub.close(); await store.close(); db.close(); }
  });

  it("wires the same activation helper in both production entry points before the pruning barrier", async () => {
    const headless = await readFile(new URL("../gateway/headless.ts", import.meta.url), "utf8");
    const packaged = await readFile(new URL("../../../scripts/gateway-serve-impl.mjs", import.meta.url), "utf8");
    expect(headless).toContain("await startGatewayOutboundFanout(await startGatewayHookService(), hotCache)");
    expect(packaged.indexOf("await startGatewayOutboundFanout(hooks, hotCache)")).toBeGreaterThan(0);
    expect(packaged.indexOf("await startGatewayOutboundFanout(hooks, hotCache)")).toBeLessThan(packaged.indexOf("releaseGatewayHotCacheBootstrap();"));
  });
});
