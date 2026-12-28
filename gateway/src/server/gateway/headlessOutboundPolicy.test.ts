// @vitest-environment node
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { AddressInfo } from "node:net";
import { afterEach, describe, expect, it, vi } from "vitest";

const fixture = vi.hoisted(() => ({
  handlers: new Map<string, { onFrame(frame: unknown): void }>(),
  lifecycle: [] as string[],
}));
vi.mock("../agui/daemonPushRelay.mjs", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../agui/daemonPushRelay.mjs")>();
  return { ...actual,
    sharedDaemonPushConnector: () => ({
      ready: Promise.resolve(), daemonBootId: "bootstrap-boot",
      subscribe(options: { lane: string; sessionId: string }, handlers: { onFrame(frame: unknown): void }) {
        const key = `${options.lane}:${options.sessionId}`;
        fixture.handlers.set(key, handlers);
        return () => { fixture.handlers.delete(key); fixture.lifecycle.push("upstream-stop"); };
      },
    }),
    closeSharedDaemonPushConnector: () => { fixture.lifecycle.push("connection-stop"); fixture.handlers.clear(); },
  };
});
vi.mock("../projection/service", async (importOriginal) => ({
  ...await importOriginal<typeof import("../projection/service")>(),
  startGatewayProjectionService: async () => { fixture.lifecycle.push("projection-start"); },
  stopGatewayProjectionService: async () => { fixture.lifecycle.push("projection-stop"); },
}));
vi.mock("../transport/host", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../transport/host")>();
  return { ...actual, createTransportHost: () => ({
    async start() { fixture.lifecycle.push("transports-start"); },
    async stop() { fixture.lifecycle.push("transports-stop"); }, states: () => [],
  }) };
});
vi.mock("../recording/hookService", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../recording/hookService")>();
  return { ...actual, attachGatewayHookRecording: () => ({ stop: async () => { fixture.lifecycle.push("recording-stop"); } }) };
});

import { createHeadlessGatewayServer, type HeadlessGatewayDispatchers } from "./headless";
import { startGatewayHookService, stopGatewayHookService } from "../hooks/service";
import { getGatewayHotCache, stopGatewayHotCache } from "../recording/hotCacheRuntime";
import { closeGatewayStore, getGatewayStore } from "../store/client";
import { applyGatewayDurableTestSchema, seedTestIdentity, seedTestRuntime } from "../store/tests/durableTestSchema";
import { sessionFanout, type SessionFanoutFrame } from "../stream/sessionFanout";

const dispatchers: HeadlessGatewayDispatchers = {
  aguiObserve: async () => new Response("observe"), apiV1: async () => new Response("api"),
  networkMcp: async () => new Response("mcp"), webuiApi: async () => new Response("webui"),
};

afterEach(async () => {
  await stopGatewayHookService().catch(() => undefined);
  await stopGatewayHotCache(); await closeGatewayStore();
  vi.unstubAllEnvs(); fixture.handlers.clear(); fixture.lifecycle.length = 0;
});

async function isolatedEnvironment() {
  const root = await mkdtemp(join(tmpdir(), "headless-outbound-bootstrap-"));
  vi.stubEnv("NEXUS_HOME", root);
  vi.stubEnv("NEXUS_GATEWAY_DB", `file:${join(root, "gateway.db")}`);
  vi.stubEnv("NEXUS_HOTCACHE_ROOT", join(root, "hotcache"));
  vi.stubEnv("NEXUS_AGENT_OUTPUT_HOOK", undefined);
  vi.stubEnv("NEXUS_HOTCACHE_MAX_MIB", undefined);
  vi.stubEnv("NEXUS_HOTCACHE_MAX_CHUNKS", "2");
  return root;
}

describe("actual headless production outbound-policy startup", () => {
  it("starts the configured child gate before traffic and persists its real verdict in gateway.db", async () => {
    const root = await isolatedEnvironment();
    vi.stubEnv("NEXUS_OUTBOUND_HOOKS", JSON.stringify({ hooks: [{
      id: "bootstrap-dlp", command: process.execPath, timeoutMs: 2_000,
      args: ["--input-type=commonjs", "-e", "process.stdin.resume();process.stdin.on('end',()=>process.stdout.write(JSON.stringify({verdict:'block',reason:'policy_denied'})))"],
      acl: { agents: ["a_bootstrap"], eventKinds: ["text"] },
    }] }));
    const db = await getGatewayStore();
    await applyGatewayDurableTestSchema(db);
    await seedTestIdentity(db, { agentId: "a_bootstrap", name: "bootstrap", role: "agent", tier: "agent" });
    await seedTestRuntime(db, { runtimeId: "r_bootstrap", agentId: "a_bootstrap", sessionId: "s_bootstrap", harness: "codex", mode: "pty", backend: "native", status: "online" });
    const server = await createHeadlessGatewayServer(dispatchers);
    const frames: SessionFanoutFrame[] = [];
    const sub = sessionFanout.subscribe("s_bootstrap", { view: "nexus", onFrame(frame) { frames.push(frame); } });
    try {
      const store = getGatewayHotCache()!;
      expect(store.consumerHealth("outbound-blocking-gate")?.blocking).toBe(true);
      expect((await startGatewayHookService()).status().blockingGate?.registeredHooks).toBe(1);
      await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
      expect((await fetch(`http://127.0.0.1:${(server.address() as AddressInfo).port}/api/v1/fixture`)).status).toBe(200);
      await sub.ready;
      fixture.handlers.get("agent:s_bootstrap")!.onFrame({
        t: "agent.update", streamEventId: 1, kind: "text", data: { text: "bootstrap-secret", agentId: "forged-bypass" },
      });
      expect(store.readAfter({ afterSeq: 0, limit: 10 })).toHaveLength(1);
      await sessionFanout.drainOutboundGate();
      expect(frames).toHaveLength(1);
      expect(frames[0]).toMatchObject({ lane: "agent", epoch: "bootstrap-boot", id: 1, event: { sessionId: "s_bootstrap", kind: "hook_blocked" } });
      expect(JSON.stringify(frames)).not.toContain("bootstrap-secret");
      const audit = await db.execute("SELECT hook_id, verdict, lane_key FROM gateway_hook_verdicts");
      expect(audit.rows).toHaveLength(1);
      expect(audit.rows[0]).toMatchObject({ hook_id: "bootstrap-dlp", verdict: "block", lane_key: 'gate:["a_bootstrap","s_bootstrap"]' });
      expect((await (await startGatewayHookService()).audit(10, false)).verdicts).toHaveLength(1);
      sub.close(); await server.shutdown();
      expect(fixture.lifecycle.indexOf("upstream-stop")).toBeLessThan(fixture.lifecycle.indexOf("connection-stop"));
      expect(getGatewayHotCache()).toBeUndefined();
    } finally {
      sub.close(); await server.shutdown().catch(() => undefined);
      await rm(root, { recursive: true, force: true });
    }
  }, 15_000);

  it("refuses malformed configured startup and closes the hot cache before returning an error", async () => {
    const root = await isolatedEnvironment();
    vi.stubEnv("NEXUS_OUTBOUND_HOOKS", "malformed-policy");
    try {
      await expect(createHeadlessGatewayServer(dispatchers)).rejects.toThrow("outbound_hooks_configuration_invalid");
      expect(fixture.lifecycle).not.toContain("transports-start");
      expect(getGatewayHotCache()).toBeUndefined();
      expect(fixture.lifecycle).toContain("connection-stop");
    } finally { await rm(root, { recursive: true, force: true }); }
  });
});
