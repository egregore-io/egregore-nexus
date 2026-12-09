// @vitest-environment node
import { describe, expect, it, vi } from "vitest";
import { createClient } from "@libsql/client";
import { Kind, Locality, Tier } from "@shared/types";
import { makeDispatch } from "../../routes/api/v1/$";
import { localOperatorCaller } from "../auth/webAuthMode";
import { initSchema } from "../conversation/store";
import { issueBearerToken } from "../identity/bearer";
import { PeerLinkError, type PeerLinkManager } from "../peer/manager";
import type { PeerHomeAuthorizedContext } from "../peer/sessionProxy";
import type { ApiDeps } from "./http";
import { handle, restCapabilityRoutes } from "./router";
import { asLocalOperator, testLocalOperatorDeps } from "../../test/localOperator";

function fixture() {
  const link = { node: "earl", visibility: { mode: "none", agentIds: [] } };
  const setVisibility = vi.fn(async () => link);
  const createInvite = vi.fn(async (_input: Record<string, unknown>) => ({ inviteCode: "fixture-invite", linkProtocolVersion: 2 }));
  const inspectInviteToken = vi.fn(async (_token: string, _version?: number) => ({
    status: "valid", linkProtocolVersion: 2,
  }));
  const consume = vi.fn();
  const manager = { localNodeName: "local", setVisibility, createInvite, inspectInviteToken, acceptInvite: consume };
  const db = vi.fn(async () => { throw new Error("unexpected storage access"); });
  const peerLinks = () => manager as unknown as PeerLinkManager;
  const deps: ApiDeps = { db, peerLinks };
  const post = (path: string, body: unknown, authenticated = true) => handle({
    method: "POST", path, query: {}, headers: {}, body,
    ...(authenticated ? { caller: localOperatorCaller() } : {}),
  }, deps);
  return { link, setVisibility, createInvite, inspectInviteToken, consume, db, peerLinks, post };
}

function request(path: string, body: unknown, headers: Record<string, string> = {}) {
  return new Request(`http://127.0.0.1:4100/api/v1${path}`, {
    method: "POST", headers: { "content-type": "application/json", ...headers }, body: JSON.stringify(body),
  });
}

describe("T1005 link visibility and T1006 invite preview controls", () => {
  it("registers an authenticated visibility command and forwards the selector unchanged", async () => {
    const f = fixture();
    expect(restCapabilityRoutes()).toContainEqual(expect.objectContaining({
      method: "POST", path: "/api/v1/links/{node}/visibility", auth: true,
    }));
    const visibility = " Alice; a_bob|Existing-Group ";
    const response = await f.post("/api/v1/links/EARL/visibility", { visibility });
    expect(response).toEqual({ status: 200, body: { ok: true, link: f.link } });
    expect(f.setVisibility).toHaveBeenCalledExactlyOnceWith("earl", visibility);
    expect(f.db).not.toHaveBeenCalled();
  });

  it("keeps invite visibility optional and forwards a supplied string without normalization", async () => {
    const f = fixture();
    expect((await f.post("/api/v1/links/invites", { mode: "talk" })).status).toBe(201);
    expect(f.createInvite.mock.calls[0]?.[0]).not.toHaveProperty("visibility");
    const visibility = " a_alice,Team ";
    expect((await f.post("/api/v1/links/invites", { visibility })).status).toBe(201);
    expect(f.createInvite).toHaveBeenLastCalledWith({ visibility, ownerName: undefined });
  });

  it.each([{}, { visibility: 1 }, { visibility: "all", grants: [] }, { visibility: "x".repeat(16_385) }])(
    "rejects malformed visibility bodies before mutation: %j", async body => {
      const f = fixture();
      expect((await f.post("/api/v1/links/earl/visibility", body)).status).toBe(400);
      expect(f.setVisibility).not.toHaveBeenCalled();
    },
  );

  it("passes protocol version to read-only preview and preserves actionable upgrade failures", async () => {
    const f = fixture();
    const response = await f.post("/api/v1/peer/invite-preview", { token: "fixture-token", linkProtocolVersion: 2 }, false);
    expect(response).toEqual({ status: 200, body: { status: "valid", linkProtocolVersion: 2 } });
    expect(f.inspectInviteToken).toHaveBeenCalledExactlyOnceWith("fixture-token", 2);
    f.inspectInviteToken.mockRejectedValueOnce(new PeerLinkError("link_protocol_upgrade_required", "Update both nodes and renew the invite", 426));
    expect(await f.post("/api/v1/peer/invite-preview", { token: "fixture-token" }, false)).toEqual({
      status: 426, body: { error: { code: "link_protocol_upgrade_required", message: "Update both nodes and renew the invite" } },
    });
    expect(f.inspectInviteToken).toHaveBeenLastCalledWith("fixture-token", undefined);
    expect(f.consume).not.toHaveBeenCalled();
  });

  it.each([0, -1, 1.5, "2", null])("rejects invalid preview protocol version %j", async linkProtocolVersion => {
    const f = fixture();
    expect((await f.post("/api/v1/peer/invite-preview", { token: "fixture-token", linkProtocolVersion }, false)).status).toBe(400);
    expect(f.inspectInviteToken).not.toHaveBeenCalled();
  });

  it("uses the existing local link-admin fence, including socket and forwarded-header checks", async () => {
    const f = fixture();
    // The local link admin is the local operator (its daemon token); forwarded requests stay refused.
    const local = asLocalOperator(makeDispatch({ ...testLocalOperatorDeps, db: f.db, peerLinks: f.peerLinks, authMode: "local-operator", remoteAddress: "127.0.0.1", requireLocalSocket: true }));
    expect((await local(request("/links/earl/visibility", { visibility: "none" }))).status).toBe(200);
    expect(f.setVisibility).toHaveBeenCalledOnce();
    const forwardedHeaders: Record<string, string>[] = [{ "x-forwarded-for": "127.0.0.1" }, { forwarded: "for=127.0.0.1" }];
    for (const headers of forwardedHeaders) {
      expect((await local(request("/links/earl/visibility", { visibility: "all" }, headers))).status).toBe(403);
    }
    const remote = makeDispatch({ db: f.db, peerLinks: f.peerLinks, authMode: "local-operator", remoteAddress: "203.0.113.1", requireLocalSocket: true });
    expect((await remote(request("/links/earl/visibility", { visibility: "all" }))).status).toBe(403);
    expect(f.setVisibility).toHaveBeenCalledOnce();
  });

  it("refuses agent credentials and peer-authorized contexts before visibility mutation", async () => {
    const f = fixture();
    const db = createClient({ url: ":memory:" });
    await initSchema(db);
    try {
      const issued = await issueBearerToken({ actor: {
        name: "agent", agentId: "a_agent", project: "default", kind: Kind.Agent,
        locality: Locality.Local, tier: Tier.Agent, scopes: ["admin:*"], credentialFacet: "machine",
      }, scopes: ["admin:*"] }, { db, now: Date.now });
      const dispatch = makeDispatch({ db: async () => db, peerLinks: f.peerLinks, authMode: "local-operator", remoteAddress: "127.0.0.1", requireLocalSocket: true });
      expect((await dispatch(request("/links/earl/visibility", { visibility: "all" }, { authorization: `Bearer ${issued.accessToken}` }))).status).toBe(403);
      const peer: PeerHomeAuthorizedContext = {
        peerNode: "remote", linkGeneration: 1, linkMode: "owner", operation: "session.read",
        caller: { name: "peer", project: "default", kind: Kind.Agent, locality: Locality.External, tier: Tier.Agent },
        target: { agentId: "a_agent", sessionId: "s_agent", runtimeId: "r_agent" },
      };
      expect((await dispatch(request("/links/earl/visibility", { visibility: "all" }), peer)).status).toBe(403);
      expect((await dispatch(request("/links/earl/visibility", { visibility: "all" }), { ...peer, caller: localOperatorCaller() })).status).toBe(403);
      expect(f.setVisibility).not.toHaveBeenCalled();
    } finally { db.close(); }
  });
});
