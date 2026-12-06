// @vitest-environment node
import { describe, expect, it, vi } from "vitest";
import { localOperatorCaller } from "../auth/webAuthMode";
import { PeerLinkError, type PeerLinkManager } from "../peer/manager";
import type { ApiDeps } from "./http";
import { handle } from "./router";

function fixture() {
  const link = { node: "owner", visibility: { mode: "selected", agentIds: ["a_alice"], groups: [] } };
  const change = { added: [{ kind: "agent", agentId: "a_alice" }], removed: [], unchanged: [], warnings: [] };
  const setVisibility = vi.fn(async () => link);
  const changeVisibility = vi.fn(async () => ({ link, change }));
  const manager = { localNodeName: "local", setVisibility, changeVisibility };
  const db = vi.fn(async () => { throw new Error("unexpected storage access"); });
  const deps: ApiDeps = { db, peerLinks: () => manager as unknown as PeerLinkManager };
  const post = (body: unknown) => handle({
    method: "POST", path: "/api/v1/links/OWNER/visibility", query: {}, headers: {}, body, caller: localOperatorCaller(),
  }, deps);
  return { link, change, setVisibility, changeVisibility, post };
}

describe("link visibility add/remove body", () => {
  it("forwards add and remove unchanged to the atomic delta and returns the change", async () => {
    const f = fixture();
    expect(await f.post({ add: " alice,team ", remove: "bravo" })).toEqual({
      status: 200, body: { ok: true, link: f.link, change: f.change },
    });
    expect(f.changeVisibility).toHaveBeenCalledExactlyOnceWith("owner", { add: " alice,team ", remove: "bravo" });
    expect(await f.post({ remove: "bravo" })).toMatchObject({ status: 200 });
    expect(f.changeVisibility).toHaveBeenLastCalledWith("owner", { add: undefined, remove: "bravo" });
    expect(f.setVisibility).not.toHaveBeenCalled();
  });

  it("keeps the replace form on setVisibility with its existing response", async () => {
    const f = fixture();
    expect(await f.post({ visibility: "none" })).toEqual({ status: 200, body: { ok: true, link: f.link } });
    expect(f.setVisibility).toHaveBeenCalledExactlyOnceWith("owner", "none");
    expect(f.changeVisibility).not.toHaveBeenCalled();
  });

  it.each([{}, { visibility: "all", add: "alice" }, { visibility: "all", remove: "bravo" }, { add: 1 },
    { remove: "x".repeat(16_385) }, { add: "alice", extra: true }])(
    "rejects ambiguous or malformed bodies before mutation: %j", async body => {
      const f = fixture();
      expect((await f.post(body)).status).toBe(400);
      expect(f.setVisibility).not.toHaveBeenCalled();
      expect(f.changeVisibility).not.toHaveBeenCalled();
    },
  );

  it("returns the refusal for removing from all as a 409 with its code", async () => {
    const f = fixture();
    f.changeVisibility.mockRejectedValueOnce(new PeerLinkError("visibility_is_all", "Visibility for owner is 'all'; set an explicit list first", 409));
    expect(await f.post({ remove: "bravo" })).toEqual({
      status: 409, body: { error: { code: "visibility_is_all", message: "Visibility for owner is 'all'; set an explicit list first" } },
    });
  });
});
