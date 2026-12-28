// @vitest-environment node
import { createClient } from "@libsql/client";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";

import { asLocalOperator, testLocalOperatorDeps } from "../test/localOperator";
import { createHookDecisionsClient, type HookDecisionsClient } from "./hookDecisionsClient.mjs";
import { makeDispatch } from "./httpApi/v1/$";
import { applyGatewayDurableTestSchema } from "./store/tests/durableTestSchema";

const SESSION_ROUTE = "http://127.0.0.1/api/v1/sessions/s_ask/acp-requests";
const GLOBAL_ROUTE = "http://127.0.0.1/api/v1/permissions";
const UNAVAILABLE = {
  error: { code: "hook_decisions_unavailable", message: expect.any(String) },
};

describe("permission requests when the daemon service cannot be reached", () => {
  const cleanups: Array<() => unknown> = [];
  afterEach(async () => {
    for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
  });

  async function gateway(hookDecisions: HookDecisionsClient) {
    const db = createClient({ url: ":memory:" });
    cleanups.push(() => db.close());
    await applyGatewayDurableTestSchema(db);
    await db.execute(
      "INSERT INTO identities_directory_v1 (agent_id, name, tier, status, updated_at) VALUES ('a_ask', 'ask', 'agent', 'online', 1)",
    );
    await db.execute(
      "INSERT INTO core_shared_runtime_status_v1 (runtime_id, session_id, agent_id, harness, mode, status, updated_at) VALUES ('s_ask', 's_ask', 'a_ask', 'opencode', 'headless', 'online', 1)",
    );
    return asLocalOperator(
      makeDispatch({
        ...testLocalOperatorDeps,
        db: async () => db,
        canonicalDb: () => db,
        authMode: "local-operator",
        hookDecisions,
      } as Parameters<typeof makeDispatch>[0]),
    );
  }

  it.each([SESSION_ROUTE, GLOBAL_ROUTE])("answers 503 and no list on %s", async (route) => {
    const home = await mkdtemp(join(tmpdir(), "nexus-hook-absent-"));
    cleanups.push(() => rm(home, { recursive: true, force: true }));
    const client = createHookDecisionsClient({ nexusHome: home });
    cleanups.push(() => client.close());
    const response = await (await gateway(client))(new Request(route));
    expect(response.status).toBe(503);
    expect(await response.json()).toEqual(UNAVAILABLE);
  });

  it.each([SESSION_ROUTE, GLOBAL_ROUTE])("answers 200 with a real empty list from the service on %s", async (route) => {
    const service = {
      list: async () => [],
      subscribe: () => () => {},
      respond: async () => ({ status: 404, body: null }),
      close: () => {},
    } satisfies HookDecisionsClient;
    const response = await (await gateway(service))(new Request(route));
    expect(response.status).toBe(200);
    expect(await response.json()).toMatchObject({ items: [] });
  });
});
