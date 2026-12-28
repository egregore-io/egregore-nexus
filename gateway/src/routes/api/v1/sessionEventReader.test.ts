import { spawn } from "node:child_process";
import { readFileSync } from "node:fs";
import type { AddressInfo } from "node:net";
import { resolve } from "node:path";
import { createClient } from "@libsql/client";
import { describe, expect, it, vi } from "vitest";
import { initSchema } from "@server/conversation/store";
import { issueBearerToken } from "@server/identity/bearer";
import { migrateGatewayStore } from "@server/store/migrations";
import { applyGatewayDurableTestSchema, seedTestIdentity, seedTestRuntime } from "@server/store/tests/durableTestSchema";
import { Kind, Tier } from "@shared/types";
import type { CommandIntentSender } from "@server/api/http";
import type { DaemonPushConnection } from "@server/agui/daemonPushRelay.mjs";
import { createHeadlessGatewayServer } from "@server/gateway/headless";
import { makeDispatch } from "./$";

const fixture = JSON.parse(readFileSync(resolve(__dirname, "../../../../../sdk/fixtures/session-events.json"), "utf8"));

async function source() {
  const db = createClient({ url: ":memory:" });
  const canonical = createClient({ url: ":memory:" });
  await initSchema(db);
  await migrateGatewayStore(canonical);
  await applyGatewayDurableTestSchema(canonical);
  await seedTestIdentity(canonical, { agentId: "a_fixture", name: "fixture", owner: "fixture-project", role: "agent", tier: "agent", metadataJson: '{"ownerAgentId":"a_owner"}' });
  await seedTestRuntime(canonical, { runtimeId: "r_fixture", agentId: "a_fixture", sessionId: "s_fixture", harness: "claude", mode: "headed", status: "online" });
  let sequence = 0;
  async function token(owner: string) {
    return (await issueBearerToken({ actor: {
      name: "fixture-reader", agentId: owner, project: "fixture-project", kind: Kind.Agent,
      tier: Tier.Agent, credentialFacet: "machine", scopes: ["message:read"],
    }, scopes: ["message:read"] }, {
      db, now: () => 2_000_000, genId: () => `token_${++sequence}`,
      randomSecret: (prefix) => `${prefix}_synthetic_${++sequence}`,
    })).accessToken;
  }
  const close = vi.fn();
  const submit = vi.fn(async () => ({}));
  const connector = vi.fn((): DaemonPushConnection => ({
    ready: Promise.resolve(), daemonBootId: "boot-fixture", close,
    subscribe(subscription, handlers) {
      expect(subscription).toEqual({ lane: "agent", sessionId: "s_fixture", afterId: 0 });
      for (const row of fixture.events) handlers.onFrame({ t: "agent.update", sessionId: row.event.sessionId,
        kind: row.event.kind, streamEventId: row.event.data.streamEventId, data: row.event.data });
      return () => {};
    },
  }));
  const dispatch = makeDispatch({
    db: async () => db, canonicalDb: () => canonical, authMode: "remote", now: () => 2_000_000,
    commands: { submit } as CommandIntentSender,
    sessionEvents: { retainedConnector: connector },
  });
  return { dispatch, connector, close, submit, token, dispose: () => { db.close(); canonical.close(); } };
}

const path = "/api/v1/agent-sessions/s_fixture/events?view=nexus&replay=retained&agentId=a_fixture&expectedSessionId=s_fixture";

describe("authenticated SDK session reader boundary", () => {
  it("authorizes exact parent observation and releases its private source without sending commands", async () => {
    const fixtureSource = await source();
    let response: Response | undefined;
    try {
      response = await fixtureSource.dispatch(new Request(`http://localhost${path}`, {
        headers: { authorization: `Bearer ${await fixtureSource.token("a_owner")}` },
      }));
      expect(response.status).toBe(200);
      await vi.waitFor(() => expect(fixtureSource.connector).toHaveBeenCalledOnce(), { timeout: 500 });
      expect(response.headers.get("x-nexus-agent-id")).toBe("a_fixture");
      expect(response.headers.get("x-nexus-session-id")).toBe("s_fixture");
      const reader = response.body!.getReader();
      const received = [];
      for (let i = 0; i <= fixture.events.length; i++) {
        received.push(JSON.parse(new TextDecoder().decode((await reader.read()).value).slice(6).trim()));
      }
      expect(received).toEqual([fixture.source, ...fixture.events]);
      await reader.cancel();
      expect(fixtureSource.close).toHaveBeenCalledOnce();
      expect(fixtureSource.submit).not.toHaveBeenCalled();
    } finally {
      await response?.body?.cancel().catch(() => undefined);
      fixtureSource.dispose();
    }
  });

  it("rejects missing auth, wrong ownership and stale bindings before opening a source", async () => {
    const fixtureSource = await source();
    try {
      for (const [requestPath, owner, status] of [
        [path, null, 401], [path, "a_intruder", 403],
        [path.replace("expectedSessionId=s_fixture", "expectedSessionId=s_other"), "a_owner", 400],
        [path.replace("agentId=a_fixture", "agentId=a_other"), "a_owner", 404],
      ] as const) {
        const response = await fixtureSource.dispatch(new Request(`http://localhost${requestPath}`, {
          headers: owner ? { authorization: `Bearer ${await fixtureSource.token(owner)}` } : {},
        }));
        expect(response.status).toBe(status);
      }
      expect(fixtureSource.connector).not.toHaveBeenCalled();
      expect(fixtureSource.submit).not.toHaveBeenCalled();
    } finally { fixtureSource.dispose(); }
  });

  // Cross-runtime validation is opt-in: ordinary Gateway contributors need not install Python.
  it.skipIf(!process.env.SDK_TEST_PYTHON)("consumes real authenticated Gateway HTTP through the packaged Python reader", async () => {
    const fixtureSource = await source();
    const unused = async () => new Response(null, { status: 404 });
    const server = await createHeadlessGatewayServer({ apiV1: fixtureSource.dispatch,
      aguiObserve: unused, networkMcp: unused, webuiApi: unused }, {
      async startHooks() { return undefined; }, async startProjection() {},
      async stopProjection() {}, async stopHooks() {},
    });
    let child: ReturnType<typeof spawn> | undefined;
    try {
      await new Promise<void>((done) => server.listen(0, "127.0.0.1", done));
      const gateway = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
      child = spawn(process.env.SDK_TEST_PYTHON!, ["-I", "-c", `
import asyncio, json, os, sys
from egregore.nexus import Client
async def main():
    async with Client(os.environ["SDK_GATEWAY"], os.environ["SDK_TOKEN"]) as client:
        async with client.sessions.bind("a_fixture", "s_fixture").events.open() as stream:
            rows = []
            for _ in range(int(os.environ["SDK_EVENT_COUNT"])):
                delivery = await anext(stream)
                rows.append(delivery.envelope)
                delivery.ack()
            print(json.dumps({"events": rows, "confirmed": stream.confirmed_cursor, "isolated": sys.flags.isolated}))
asyncio.run(main())
`], { env: { ...process.env, SDK_GATEWAY: gateway, SDK_TOKEN: await fixtureSource.token("a_owner"),
        SDK_EVENT_COUNT: String(fixture.events.length) },
        stdio: ["ignore", "pipe", "pipe"] });
      let output = "", errors = "";
      child.stdout!.on("data", (chunk) => { output += chunk; });
      child.stderr!.on("data", (chunk) => { errors += chunk; });
      const exit = await new Promise<number | null>((done, reject) => {
        child!.once("error", reject); child!.once("close", done);
      });
      expect(errors).toBe("");
      expect(exit).toBe(0);
      expect(JSON.parse(output)).toEqual({ events: fixture.events, confirmed: fixture.events.at(-1).cursor, isolated: 1 });
      await vi.waitFor(() => expect(fixtureSource.close).toHaveBeenCalledOnce());
      expect(fixtureSource.submit).not.toHaveBeenCalled();
    } finally {
      child?.kill();
      server.closeAllConnections();
      await server.shutdown();
      fixtureSource.dispose();
    }
  }, 10_000);
});
