// T-1234 (ACL step 2c, Earl): a Gateway -> daemon query always carries the request's caller.
// There is no admin stand-in for a missing caller.
import { beforeEach, describe, expect, it, vi } from "vitest";
import { seedDb } from "@drizzle/__mocks__/seedDb";
import type { ReadDb } from "@drizzle/client";
import { localOperatorCaller } from "@server/auth/webAuthMode";
import { handle, type ApiDeps, type ApiRequest } from "./router";

const LOCAL_OPERATOR = localOperatorCaller("default", {
  env: {},
  homeDir: () => "/fixture/operator",
  readFile: () => "",
  userInfo: () => ({ username: "fixture-operator" }),
});

let db: ReadDb;
beforeEach(async () => {
  db = await seedDb();
});

function req(overrides: Partial<ApiRequest>): ApiRequest {
  return { method: "GET", path: "/", query: {}, headers: {}, caller: LOCAL_OPERATOR, body: undefined, ...overrides };
}

describe("T-1234: daemon queries always forward the request caller", () => {
  it.each([
    ["GET", "/api/v1/admin/settings/agent-memory", undefined, {}],
    ["PUT", "/api/v1/admin/settings/agent-memory", {}, {}],
    ["GET", "/api/v1/admin/settings/agent-memory/agents/a_1", undefined, {}],
    ["PUT", "/api/v1/admin/settings/agent-memory/agents/a_1", {}, {}],
    ["DELETE", "/api/v1/admin/settings/agent-memory/agents/a_1", undefined, {}],
    ["GET", "/api/v1/agents/a_1/lifecycle/cmd_1", undefined, { sessionId: "s_1" }],
  ])("%s %s passes the caller to the daemon", async (method, path, body, query) => {
    const daemonQuery = vi.fn(async () => ({ command: null }));
    const deps: ApiDeps = { db: () => db, daemonQuery: daemonQuery as unknown as ApiDeps["daemonQuery"] };
    await handle(req({ method, path, body, query }), deps).catch(() => undefined);
    expect(daemonQuery).toHaveBeenCalled();
    for (const call of daemonQuery.mock.calls as unknown[][]) {
      expect(call[2]).toBe(LOCAL_OPERATOR);
    }
  });
});
