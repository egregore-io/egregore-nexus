// @vitest-environment node
import { createClient } from "@libsql/client";
import { describe, expect, it } from "vitest";
import { initSchema } from "@server/conversation/store";
import { migrateGatewayStore } from "@server/store/migrations";
import { issueOperatorBearerToken } from "@server/identity/bearer";
import { makeDispatch } from "@server/httpApi/v1/$";
import { handle, type ApiDeps, type ApiRequest } from "./router";
import type { GatewayCallerIdentity } from "./http";
import { Kind, Tier } from "@shared/types";

const CALLER: GatewayCallerIdentity = {
  name: "operator-test",
  project: "nexus",
  sessionId: "s_operator_test",
  runtimeId: "s_operator_test",
  clientKey: "ck_operator_test",
  kind: Kind.Human,
  tier: Tier.Admin,
  credentialFacet: "human",
  scopes: ["admin:*"],
};

function makeRequest(overrides: Partial<ApiRequest> = {}): ApiRequest {
  return {
    method: "GET",
    path: "/api/v1/harnesses/availability",
    query: {},
    headers: {},
    caller: CALLER,
    ...overrides,
  };
}

describe("GET /api/v1/harnesses/availability", () => {
  it("dispatches read-only harness.availability over daemon IPC and returns the availability payload", async () => {
    const submitted: Array<{ kind: string; payload: unknown }> = [];
    const expected = {
      checkedAtMs: 1_700_000_000_000,
      harnesses: [
        {
          kind: "claude",
          installed: true,
          version: null,
          launchable: { headed: true, headless: true },
          signedInState: "signed_in",
        },
        {
          kind: "codex",
          installed: true,
          version: null,
          launchable: { headed: true, headless: true },
          signedInState: "unknown",
        },
        {
          kind: "agy",
          installed: false,
          version: null,
          launchable: { headed: false, headless: false },
          signedInState: "unknown",
        },
        {
          kind: "opencode",
          installed: false,
          version: null,
          launchable: { headed: false, headless: false },
          signedInState: "unknown",
        },
        {
          kind: "hermes",
          installed: false,
          version: null,
          launchable: { headed: false, headless: false },
          signedInState: "unknown",
        },
      ],
    };
    const deps: ApiDeps = {
      db: () => {
        throw new Error("db should not be called directly by getHarnessesAvailability");
      },
      commands: {
        async submit<T = unknown>(kind: string, payload: unknown): Promise<T> {
          submitted.push({ kind, payload });
          return expected as T;
        },
      },
    };

    const res = await handle(makeRequest(), deps);
    expect(res).toMatchObject({ status: 200, body: expected });
    expect(submitted).toEqual([{ kind: "harness.availability", payload: {} }]);
  });

  it("rejects unauthenticated requests with 401", async () => {
    const deps: ApiDeps = {
      db: () => {
        throw new Error("db should not be called");
      },
      commands: {
        async submit<T = unknown>(): Promise<T> {
          throw new Error("commands should not be called when unauthenticated");
        },
      },
    };
    const res = await handle(makeRequest({ caller: undefined }), deps);
    expect(res.status).toBe(401);
  });

  it("enforces agent:read scope boundary through HTTP v1 dispatch (401 unauth, 403 message:read, 200 agent:read)", async () => {
    const db = createClient({ url: ":memory:" });
    await initSchema(db);
    await migrateGatewayStore(db);
    try {
      const tokenDeps = { db, now: () => 1_700_000_000_000 };
      const msgOnly = await issueOperatorBearerToken(
        { name: "msg-reader", scopes: ["message:read"] },
        tokenDeps,
      );
      const agentReader = await issueOperatorBearerToken(
        { name: "agent-reader", scopes: ["agent:read"] },
        tokenDeps,
      );
      const submitted: string[] = [];
      const payload = {
        checkedAtMs: 1_700_000_000_000,
        harnesses: [
          {
            kind: "claude",
            installed: true,
            version: null,
            launchable: { headed: true, headless: false },
            signedInState: "unknown",
          },
        ],
      };
      const dispatch = makeDispatch({
        db: async () => db,
        canonicalDb: () => db,
        authMode: "remote",
        now: tokenDeps.now,
        commands: {
          async submit<T = unknown>(kind: string): Promise<T> {
            submitted.push(kind);
            return payload as T;
          },
        },
      });

      const unauth = await dispatch(new Request("http://localhost/api/v1/harnesses/availability"));
      expect(unauth.status).toBe(401);

      const forbidden = await dispatch(
        new Request("http://localhost/api/v1/harnesses/availability", {
          headers: { authorization: `Bearer ${msgOnly.accessToken}` },
        }),
      );
      expect(forbidden.status).toBe(403);

      const allowed = await dispatch(
        new Request("http://localhost/api/v1/harnesses/availability", {
          headers: { authorization: `Bearer ${agentReader.accessToken}` },
        }),
      );
      expect(allowed.status).toBe(200);
      expect(await allowed.json()).toEqual(payload);
      expect(submitted).toEqual(["harness.availability"]);
    } finally {
      db.close();
    }
  });
});
