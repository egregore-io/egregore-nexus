// T-1234 (ACL, Earl: "we should always be able to tell what type of thing is trying to access us").
// send_now presses a harness control. Only a human may press it, and the daemon must receive
// that human, not a "Nexus Gateway" local-operator stand-in for whoever authenticated.
import { createClient, type Client } from "@libsql/client";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { DaemonIpcCaller } from "@server/daemon/ipc";
import { initSchema } from "@server/conversation/store";
import { issueScriptCredential } from "@server/identity/script";
import { issueBearerToken } from "@server/identity/bearer";
import { Kind, Tier } from "@shared/types";
import { handleConversationSendNowPost } from "@server/command/sendNow";

const dbs: Client[] = [];
afterEach(() => { for (const db of dbs.splice(0)) db.close(); });

async function freshDb(): Promise<Client> {
  const db = createClient({ url: ":memory:" });
  dbs.push(db);
  await initSchema(db);
  return db;
}

function req(headers: Record<string, string>): Request {
  return new Request("http://127.0.0.1/api/conversation/send_now", {
    method: "POST",
    headers: { "content-type": "application/json", ...headers },
    body: JSON.stringify({ name: "target", agentId: "a_target", expectedSessionId: "s_target" }),
  });
}

describe("T-1234: send_now names the principal that pressed it", () => {
  it("refuses a non-human (script) credential and never reaches the daemon", async () => {
    const db = await freshDb();
    const { token } = await issueScriptCredential(db, {
      agentId: "a_backup", name: "backup-job", project: "default",
      sessionId: "s_backup", clientKey: "ck_backup_session",
    }, { now: Date.now() });
    const sendNow = vi.fn(async (_p: Record<string, string>, _c: DaemonIpcCaller) => ({ sent: true, sessionId: "s_target" }));
    const res = await handleConversationSendNowPost(req({ authorization: `Bearer ${token}` }), {
      env: { NEXUS_WEB_AUTH_MODE: "local-operator" },
      getIdentityDb: async () => db,
      sendNow,
    });
    expect(sendNow).not.toHaveBeenCalled();
    expect(res.status).toBe(403);
  });

  it("refuses an agent's bearer token and never reaches the daemon", async () => {
    const db = await freshDb();
    const scopes = ["agent:read", "message:send", "agent:configure"] as never[];
    const { accessToken } = await issueBearerToken({ actor: {
      name: "a_agent", project: "default", agentId: "a_agent", kind: Kind.Agent, tier: Tier.Agent,
      scopes, credentialFacet: "machine",
    }, scopes }, { db, now: Date.now });
    const sendNow = vi.fn(async (_p: Record<string, string>, _c: DaemonIpcCaller) => ({ sent: true, sessionId: "s_target" }));
    const res = await handleConversationSendNowPost(req({ authorization: `Bearer ${accessToken}` }), {
      env: { NEXUS_WEB_AUTH_MODE: "local-operator" },
      getIdentityDb: async () => db,
      sendNow,
    });
    expect(sendNow).not.toHaveBeenCalled();
    expect(res.status).toBe(403);
  });

  it("T-1296: forwards a privileged agent's bearer to the daemon as the agent itself, never as the operator", async () => {
    const db = await freshDb();
    const scopes = ["agent:read", "message:send", "agent:configure"] as never[];
    const { accessToken } = await issueBearerToken({ actor: {
      name: "trisha", project: "default", agentId: "a_trisha", kind: Kind.Agent, tier: Tier.Admin,
      sessionId: "s_trisha", clientKey: "ck_trisha", scopes, credentialFacet: "machine",
    }, scopes }, { db, now: Date.now });
    const sendNow = vi.fn(async (_p: Record<string, string>, _c: DaemonIpcCaller) => ({ sent: true, sessionId: "s_target" }));
    const res = await handleConversationSendNowPost(req({ authorization: `Bearer ${accessToken}` }), {
      env: { NEXUS_WEB_AUTH_MODE: "local-operator" },
      getIdentityDb: async () => db,
      sendNow,
    });
    expect(res.status).toBe(200);
    const caller = sendNow.mock.calls[0]![1];
    expect(caller.sessionId).not.toBe("local-operator");
    expect(caller.kind).toBe("agent");
    expect(caller.clientKey).toBe("ck_trisha");
  });
});
