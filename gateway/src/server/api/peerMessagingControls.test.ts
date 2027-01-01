// @vitest-environment node
import { describe, expect, it, vi } from "vitest";
import { handle, restCapabilityRoutes } from "./router";
import { peerInviteCreateSchema, peerSharedThreadSchema } from "./schemas";
import type { ApiDeps } from "./http";

describe("peer messaging administration surface", () => {
  it.each([
    ["GET", "/api/v1/links/owner/grants"],
    ["POST", "/api/v1/links/owner/grants"],
    ["DELETE", "/api/v1/links/owner/grants"],
    ["DELETE", "/api/v1/links/owner/grants/agent/a_alice"],
  ])("retires %s %s without calling storage or the peer manager", async (method, path) => {
    const db = vi.fn(() => { throw new Error("unexpected storage access"); });
    const peerLinks = vi.fn(() => { throw new Error("unexpected peer manager access"); });
    const deps: ApiDeps = { db, peerLinks };
    const response = await handle({ method: method!, path: path!, query: {}, headers: {} }, deps);
    expect(response.status).toBe(404);
    expect(db).not.toHaveBeenCalled();
    expect(peerLinks).not.toHaveBeenCalled();
  });

  it("removes peer grants from capabilities and preserves thread mapping, invite revocation, naming, and unrelated access controls", () => {
    const routes = restCapabilityRoutes();
    expect(routes.filter((route) => route.path.startsWith("/api/v1/links/") && route.path.includes("/grants"))).toEqual([]);
    for (const [method, path] of [
      ["POST", "/api/v1/links/invites"],
      ["DELETE", "/api/v1/links/invites/{inviteId}"],
      ["POST", "/api/v1/links/accept"],
      ["POST", "/api/v1/links/{node}/approve"],
      ["POST", "/api/v1/links/{node}/refuse"],
      ["POST", "/api/v1/links/{node}/rename"],
      ["DELETE", "/api/v1/links/{node}"],
      ["GET", "/api/v1/links/{node}/threads"],
      ["POST", "/api/v1/links/{node}/threads"],
      ["DELETE", "/api/v1/links/{node}/threads/{thread}"],
      ["POST", "/api/v1/agents/{id}/tier"],
      ["POST", "/api/v1/agents/{id}/access"],
      ["DELETE", "/api/v1/agents/{id}/access/{principal}"],
      ["POST", "/api/v1/agents/{id}/owner"],
      ["PUT", "/api/v1/mcp/acl"],
      ["DELETE", "/api/v1/relay/members/{id}"],
    ]) expect(routes).toContainEqual(expect.objectContaining({ method, path, auth: true }));
  });

  it.each(["talk", "owner"])("keeps %s invites and rejects obsolete bundled grants", (mode) => {
    const invite = { mode, node: "owner", expiresInMs: 60_000 };
    expect(peerInviteCreateSchema.parse(invite)).toEqual(invite);
    expect(peerInviteCreateSchema.safeParse({ ...invite, grants: [] }).success).toBe(false);
    expect(peerInviteCreateSchema.safeParse({
      ...invite, grants: [{ subjectKind: "agent", subjectId: "a_alice", capabilities: ["dm"] }],
    }).success).toBe(false);
    expect(peerSharedThreadSchema.parse({ thread: "review" })).toEqual({ thread: "review" });
  });
});
