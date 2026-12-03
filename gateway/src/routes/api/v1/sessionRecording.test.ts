// @vitest-environment node
import { describe, expect, it, vi } from "vitest";
import { createClient } from "@libsql/client";
import { migrateGatewayStore } from "@server/store/migrations";
import { issueBearerToken } from "@server/identity/bearer";
import { Kind, Tier } from "@shared/types";
import type { CommandIntentSender } from "@server/api/http";
import { RecordingError } from "@server/recording/config";
import type { RecordingReader } from "@server/recording/registry";
import { makeDispatch } from "./$";

async function fixture() {
  const db = createClient({ url: ":memory:" }); await migrateGatewayStore(db);
  await db.batch([
    `INSERT INTO identities VALUES ('a_fixture','fixture','default','agent','agent','{"ownerAgentId":"a_owner"}',1)`,
    `INSERT INTO runtime_descriptors (runtime_id,agent_id,session_id,harness,mode,status,updated_at) VALUES ('r_fixture','a_fixture','s_fixture','claude','headed','stopped',1)`,
  ], "write");
  const submit = vi.fn(async () => ({}));
  const history = vi.fn(async () => ({ records: [], has_before: false, has_after: false }));
  const status = vi.fn(async () => ({ state: "error", error: "writer_failed" }));
  const recording = vi.fn((): RecordingReader | undefined => ({ gateway: "http://127.0.0.1:4100", history, status }));
  const dispatch = makeDispatch({ db: async () => db, canonicalDb: () => db, authMode: "remote", commands: { submit } as CommandIntentSender, recording });
  async function token(owner = "a_owner", scopes: Array<"message:read" | "agent:read"> = ["message:read"]) {
    return (await issueBearerToken({ actor: { name: "reader", agentId: owner, project: "default", kind: Kind.Agent, tier: Tier.Agent, scopes, credentialFacet: "machine" }, scopes }, { db, now: Date.now })).accessToken;
  }
  return { db, dispatch, history, status, submit, token, recording };
}
const path = "/api/v1/agent-sessions/s_fixture";
const exact = "agentId=a_fixture&expectedSessionId=s_fixture";

describe("authorized recording/history reads", () => {
  it("reads stopped exact sessions through owner ACL without warm/input effects", async () => {
    const f = await fixture();
    try {
      const authorization = `Bearer ${await f.token()}`;
      for (const suffix of [`recording?${exact}`, `history?${exact}&limit=80`]) {
        const response = await f.dispatch(new Request(`http://local${path}/${suffix}`, { headers: { authorization } }));
        expect(response.status).toBe(200);
        expect(response.headers.get("x-nexus-agent-id")).toBe("a_fixture");
        expect(response.headers.get("x-nexus-session-id")).toBe("s_fixture");
      }
      expect(f.history).toHaveBeenCalledWith({ gateway: "http://127.0.0.1:4100", agentId: "a_fixture", sessionId: "s_fixture" }, { cursor: null, direction: "before", limit: 80 }, expect.any(AbortSignal));
      expect(f.submit).not.toHaveBeenCalled();
    } finally { f.db.close(); }
  });
  it("rejects unauthenticated, wrong-scope, foreign, missing-exact and oversized reads before invoking workers", async () => {
    const f = await fixture();
    try {
      for (const [query, token, expected, authorized] of [
        [exact, null, 401], [exact, await f.token("a_owner", ["agent:read"]), 403],
        [exact, await f.token("a_intruder"), 403], ["agentId=a_fixture", await f.token(), 400],
        [exact.replace("a_fixture", "a_other"), await f.token(), 404],
        [`${exact}&limit=201`, await f.token(), 400, true],
        [`${exact}&limit=1&limit=2`, await f.token(), 400, true],
        [`${exact}&cursor=${"x".repeat(4097)}`, await f.token(), 400, true],
      ] as const) {
        const response = await f.dispatch(new Request(`http://local${path}/history?${query}`, { headers: token ? { authorization: `Bearer ${token}` } : {} }));
        expect(response.status).toBe(expected);
        expect(response.headers.get("x-nexus-agent-id")).toBe(authorized ? "a_fixture" : null);
        expect(response.headers.get("x-nexus-session-id")).toBe(authorized ? "s_fixture" : null);
        expect(response.headers.get("x-nexus-agent-name")).toBe(authorized ? "fixture" : null);
      }
      expect(f.history).not.toHaveBeenCalled(); expect(f.status).not.toHaveBeenCalled(); expect(f.submit).not.toHaveBeenCalled();
    } finally { f.db.close(); }
  });
  it("binds authorized unavailable and failed reads, with a safe typed 400 for an invalid cursor", async () => {
    const f = await fixture();
    try {
      const authorization = `Bearer ${await f.token()}`;
      f.history.mockRejectedValueOnce(new RecordingError("invalid_cursor"));
      const invalid = await f.dispatch(new Request(`http://local${path}/history?${exact}&cursor=stale_cursor`, { headers: { authorization } }));
      expect(invalid.status).toBe(400);
      expect(await invalid.json()).toEqual({ error: { code: "invalid_cursor", message: "recording read unavailable" } });
      expect(invalid.headers.get("x-nexus-agent-id")).toBe("a_fixture");
      expect(invalid.headers.get("x-nexus-session-id")).toBe("s_fixture");
      for (const unavailable of [false, true]) {
        if (unavailable) f.recording.mockReturnValue(undefined);
        else {
          f.history.mockRejectedValue(new Error("PRIVATE_NATIVE_DETAIL"));
          f.status.mockRejectedValue(new RecordingError("recording_worker_closed"));
        }
        for (const route of ["recording", "history"]) {
          const response = await f.dispatch(new Request(`http://local${path}/${route}?${exact}`, { headers: { authorization } }));
          expect(response.status).toBe(503);
          expect(response.headers.get("x-nexus-agent-id")).toBe("a_fixture");
          expect(response.headers.get("x-nexus-session-id")).toBe("s_fixture");
          expect(await response.text()).not.toContain("PRIVATE_NATIVE_DETAIL");
        }
      }
      expect(f.submit).not.toHaveBeenCalled();
    } finally { f.db.close(); }
  });
});
