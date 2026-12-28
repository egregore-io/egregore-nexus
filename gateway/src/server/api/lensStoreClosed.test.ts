import { Kind, Locality, Tier } from "@shared/types";
import { describe, expect, it, vi } from "vitest";

import { checkDevicePrincipalApiRoute } from "../devices/auth";
import { isDevicePrincipalAllowedApiRoute } from "../remote/tunnelProtocol";
import type { ApiDeps, ApiRequest, GatewayCallerIdentity } from "./http";
import { handle, restCapabilityRoutes } from "./router";

const askNexus = vi.hoisted(() => vi.fn());
vi.mock("@server/daemon/ipc", async (original) => ({
  ...(await original<typeof import("@server/daemon/ipc")>()),
  callDaemonQuery: askNexus,
}));

const person: GatewayCallerIdentity = {
  name: "local-owner",
  project: "default",
  kind: Kind.Human,
  locality: Locality.Local,
  tier: Tier.Admin,
  credentialFacet: "local",
  sessionLocality: "local",
};
const phone = {
  ...person,
  devicePrincipal: { scopes: new Set(["read", "message", "operate"]) },
} as unknown as GatewayCallerIdentity;

describe("the closed Lens store", () => {
  it.each([
    ["POST", "read"],
    ["POST", "batch"],
    ["GET", "receipts/m1"],
    ["GET", "changes"],
  ])("refuses %s %s", async (method, action) => {
    const path = `/api/v1/lens/store/${action}`;
    const request = { method, path, headers: {}, query: {}, body: {}, caller: person } as ApiRequest;

    const answer = await handle(request, {} as ApiDeps);

    expect(answer.status).toBe(404);
    expect(answer.body).toMatchObject({ error: { code: "not_available", message: "not available" } });
    expect(askNexus).not.toHaveBeenCalled();
    expect(isDevicePrincipalAllowedApiRoute(method, path)).toBe(false);
    expect(checkDevicePrincipalApiRoute(phone, method, path)?.status).toBe(403);
  });

  it("is not among the routes the Gateway offers", () => {
    expect(restCapabilityRoutes().filter((route) => route.path.includes("/lens/store"))).toEqual([]);
  });
});
