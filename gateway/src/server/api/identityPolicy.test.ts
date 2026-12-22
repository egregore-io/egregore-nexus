// @vitest-environment node
// T-1241 Slice 3: local-operator/Lens-only Gateway routes for process identity audit and
// per-gap enforcement switches (`local.auth.identity_audit`, `local.auth.identity_policy.*`).
import { beforeEach, describe, expect, it, vi } from "vitest";
import { seedDb } from "@drizzle/fixtures/seedDb";
import type { ReadDb } from "@drizzle/client";
import { Kind, Tier } from "@shared/types";
import { localOperatorCaller } from "@server/auth/webAuthMode";
import { handle, restCapabilityRoutes, type ApiDeps, type ApiRequest } from "./router";
import type { GatewayCallerIdentity } from "./http";

const LOCAL_OPERATOR = localOperatorCaller("default", {
  env: {},
  homeDir: () => "/fixture/operator",
  readFile: () => "",
  userInfo: () => ({ username: "fixture-operator" }),
});

const PRIVILEGED_AGENT: GatewayCallerIdentity = {
  name: "triage",
  project: "default",
  sessionId: "s_triage",
  runtimeId: "s_triage",
  agentId: "a_triage",
  clientKey: "ck_triage",
  kind: Kind.Agent,
  tier: Tier.Admin,
  scopes: ["admin:*"],
};

const REGULAR_AGENT: GatewayCallerIdentity = {
  ...PRIVILEGED_AGENT,
  name: "kernel",
  sessionId: "s_kernel",
  runtimeId: "s_kernel",
  agentId: "a_kernel",
  tier: Tier.Agent,
  scopes: [],
};

let db: ReadDb;
beforeEach(async () => {
  db = await seedDb();
});

function req(overrides: Partial<ApiRequest>): ApiRequest {
  return {
    method: "GET",
    path: "/api/v1/auth/identity-audit",
    query: {},
    headers: {},
    caller: LOCAL_OPERATOR,
    body: undefined,
    ...overrides,
  };
}

function depsWith(daemonQuery: unknown): ApiDeps {
  return {
    db: () => db,
    commands: { submit: vi.fn(async () => ({})) } as never,
    daemonQuery: daemonQuery as ApiDeps["daemonQuery"],
  };
}

describe("Gateway identity audit & policy routes", () => {
  it("exposes all three auth identity endpoints in restCapabilityRoutes", () => {
    const routes = restCapabilityRoutes();
    expect(routes).toEqual(
      expect.arrayContaining([
        expect.objectContaining({ method: "GET", path: "/api/v1/auth/identity-audit" }),
        expect.objectContaining({ method: "GET", path: "/api/v1/auth/identity-policy" }),
        expect.objectContaining({ method: "PUT", path: "/api/v1/auth/identity-policy" }),
      ]),
    );
  });

  it("forwards GET /api/v1/auth/identity-audit with validated limit for local operator", async () => {
    const daemonQuery = vi.fn(async () => ({
      policy: {
        enforceProcessAncestry: false,
        enforceSessionKeyProof: false,
        enforceOperatorTty: false,
        enforceProvenanceKind: false,
      },
      activeSessionKeys: 2,
      trackedRootProcesses: 2,
      counts: { wouldDeny: 0, denied: 0, provenanceWouldChange: 0, provenanceEnforced: 0 },
      events: [],
    }));
    const res = await handle(
      req({ method: "GET", path: "/api/v1/auth/identity-audit", query: { limit: "25" } }),
      depsWith(daemonQuery),
    );
    expect(res.status).toBe(200);
    expect(daemonQuery).toHaveBeenCalledWith(
      "local.auth.identity_audit",
      { limit: 25 },
      LOCAL_OPERATOR,
    );
  });

  it("rejects invalid limit query on GET /api/v1/auth/identity-audit with 400", async () => {
    const daemonQuery = vi.fn();
    const res = await handle(
      req({ method: "GET", path: "/api/v1/auth/identity-audit", query: { limit: "9999" } }),
      depsWith(daemonQuery),
    );
    expect(res.status).toBe(400);
    expect(daemonQuery).not.toHaveBeenCalled();
  });

  it("forwards GET and PUT /api/v1/auth/identity-policy for local operator", async () => {
    const daemonQuery = vi.fn(async (method: string, params: Record<string, unknown>) => ({
      method,
      params,
      policy: {
        enforceProcessAncestry: true,
        enforceSessionKeyProof: false,
        enforceOperatorTty: false,
        enforceProvenanceKind: false,
      },
    }));

    const getRes = await handle(
      req({ method: "GET", path: "/api/v1/auth/identity-policy" }),
      depsWith(daemonQuery),
    );
    expect(getRes.status).toBe(200);
    expect(daemonQuery).toHaveBeenCalledWith("local.auth.identity_policy.get", {}, LOCAL_OPERATOR);

    const putRes = await handle(
      req({
        method: "PUT",
        path: "/api/v1/auth/identity-policy",
        body: { enforceProcessAncestry: true },
      }),
      depsWith(daemonQuery),
    );
    expect(putRes.status).toBe(200);
    expect(daemonQuery).toHaveBeenCalledWith(
      "local.auth.identity_policy.set",
      { enforceProcessAncestry: true },
      LOCAL_OPERATOR,
    );
  });

  it("rejects empty or unknown policy patches with 400", async () => {
    const daemonQuery = vi.fn();
    const emptyRes = await handle(
      req({ method: "PUT", path: "/api/v1/auth/identity-policy", body: {} }),
      depsWith(daemonQuery),
    );
    expect(emptyRes.status).toBe(400);

    const extraRes = await handle(
      req({
        method: "PUT",
        path: "/api/v1/auth/identity-policy",
        body: { enforceProcessAncestry: true, extraFlag: true },
      }),
      depsWith(daemonQuery),
    );
    expect(extraRes.status).toBe(400);
    expect(daemonQuery).not.toHaveBeenCalled();
  });

  it("forbids both regular and privileged agents from reading or mutating identity policy", async () => {
    const daemonQuery = vi.fn();
    for (const caller of [REGULAR_AGENT, PRIVILEGED_AGENT]) {
      for (const r of [
        req({ method: "GET", path: "/api/v1/auth/identity-audit", caller }),
        req({ method: "GET", path: "/api/v1/auth/identity-policy", caller }),
        req({
          method: "PUT",
          path: "/api/v1/auth/identity-policy",
          body: { enforceProcessAncestry: true },
          caller,
        }),
      ]) {
        const res = await handle(r, depsWith(daemonQuery));
        expect(res.status).toBe(403);
      }
    }
    expect(daemonQuery).not.toHaveBeenCalled();
  });
});
