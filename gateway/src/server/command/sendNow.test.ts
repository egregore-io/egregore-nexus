// T-539: POST /api/conversation/send_now — authorized caller, POST only, exact complete daemon reply.
import { createClient } from "@libsql/client";
import { describe, expect, it, vi } from "vitest";
import type { CommandIntentSender } from "@server/api/http";
import { initSchema } from "@server/conversation/store";
import type { DaemonIpcCaller } from "@server/daemon/ipc";
import { registerHuman } from "@server/identity/human";
import { handleConversationSendNowPost } from "@server/command/sendNow";
import { asLocalOperatorHandler } from "../../test/localOperator";

const LOCAL = { env: { NEXUS_WEB_AUTH_MODE: "local" } as NodeJS.ProcessEnv };

function req(body: unknown, method = "POST", cookie?: string): Request {
  return new Request("http://127.0.0.1/api/conversation/send_now", {
    method,
    headers: {
      "content-type": "application/json",
      ...(cookie ? { cookie: `nexus_human=${cookie}` } : {}),
    },
    ...(method === "GET" ? {} : { body: typeof body === "string" ? body : JSON.stringify(body) }),
  });
}

describe("send_now route", () => {
  it("forwards the exact lane with the authorized caller and returns the daemon result", async () => {
    const sendNow = vi.fn(async () => ({ sent: true, sessionId: "s_1" }));
    const res = await asLocalOperatorHandler(handleConversationSendNowPost)(
      req({ name: "trisha", agentId: "a_1", expectedSessionId: "s_1" }),
      { ...LOCAL, sendNow },
    );
    expect(res.status).toBe(200);
    expect(await res.json()).toEqual({ ok: true, result: { sent: true, sessionId: "s_1" } });
    const [params, caller] = sendNow.mock.calls[0] as unknown as [Record<string, string>, { name: string }];
    expect(params).toEqual({ name: "trisha", agentId: "a_1", expectedSessionId: "s_1" });
    expect(caller.name).toBeTruthy();
  });

  it("binds a valid Lens cookie to the local operator only in local mode", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await initSchema(db);
      const ids = ["ck_lens", "cookie_lens"];
      const { cookieToken } = await registerHuman({
        name: "Lens User", password: "fixture", project: "lens-project",
      }, {
        db,
        genId: () => ids.shift()!,
        now: Date.now,
        commands: {
          submit: (async () => ({ sessionId: "s_registered_human" })) as CommandIntentSender["submit"],
        },
      });
      const sendNow = vi.fn(async (_params: Record<string, string>, caller: DaemonIpcCaller) => {
        // Mirror the daemon's local-operator admission before acknowledging any terminal action.
        if (caller.sessionId !== "local-operator" || caller.clientKey) {
          throw new Error("send_now requires the local operator");
        }
        return { sent: true, sessionId: "s_1" };
      });
      const getIdentityDb = async () => db;
      const body = { name: "target", agentId: "a_1", expectedSessionId: "s_1" };
      const send = (mode: string) => asLocalOperatorHandler(handleConversationSendNowPost)(
        req(body, "POST", cookieToken), { env: { NEXUS_WEB_AUTH_MODE: mode }, getIdentityDb, sendNow },
      );
      const local = await send("local-operator");
      expect(local.status).toBe(200);
      expect(await local.json()).toEqual({ ok: true, result: { sent: true, sessionId: "s_1" } });
      expect(sendNow).toHaveBeenCalledWith(body, expect.objectContaining({
        project: "lens-project", sessionId: "local-operator", runtimeId: "local-operator",
        kind: "human", tier: "admin",
      }));
      const remote = await send("remote-human");
      expect(remote.status).toBe(403);
      expect(sendNow).toHaveBeenCalledTimes(1);
    } finally {
      db.close();
    }
  });

  it("treats sent:false as a valid no-op", async () => {
    const res = await asLocalOperatorHandler(handleConversationSendNowPost)(req({ name: "trisha", agentId: "a_1", expectedSessionId: "s_1" }), {
      ...LOCAL, sendNow: async () => ({ sent: false, sessionId: "s_1" }),
    });
    expect(res.status).toBe(200);
    expect((await res.json()).result.sent).toBe(false);
  });

  it("only accepts POST", async () => {
    const sendNow = vi.fn();
    const res = await asLocalOperatorHandler(handleConversationSendNowPost)(req(null, "GET"), { ...LOCAL, sendNow });
    expect(res.status).toBe(405);
    expect(sendNow).not.toHaveBeenCalled();
  });

  it("refuses an unauthenticated caller without calling the daemon", async () => {
    const sendNow = vi.fn();
    const res = await asLocalOperatorHandler(handleConversationSendNowPost)(req({ name: "trisha" }), {
      env: { NEXUS_WEB_AUTH_MODE: "remote-human" } as NodeJS.ProcessEnv, sendNow,
    });
    expect(res.status).toBe(401);
    expect(sendNow).not.toHaveBeenCalled();
  });

  it("rejects an incomplete or mismatched exact reply", async () => {
    const body = { name: "trisha", agentId: "a_1", expectedSessionId: "s_1" };
    for (const reply of [{ sent: true }, { sessionId: "s_1" }, { sent: "yes", sessionId: "s_1" }, { sent: true, sessionId: "s_other" }]) {
      const res = await asLocalOperatorHandler(handleConversationSendNowPost)(req(body), { ...LOCAL, sendNow: async () => reply });
      expect(res.status).toBe(502);
    }
  });

  it("rejects bad bodies without calling the daemon", async () => {
    const sendNow = vi.fn();
    expect((await asLocalOperatorHandler(handleConversationSendNowPost)(req("not json"), { ...LOCAL, sendNow })).status).toBe(400);
    expect((await asLocalOperatorHandler(handleConversationSendNowPost)(req({}), { ...LOCAL, sendNow })).status).toBe(400);
    expect(sendNow).not.toHaveBeenCalled();
  });

  it("maps a daemon error to 502 with its message", async () => {
    const res = await asLocalOperatorHandler(handleConversationSendNowPost)(req({ name: "trisha" }), {
      ...LOCAL, sendNow: async () => { throw new Error("no native queue"); },
    });
    expect(res.status).toBe(502);
    expect((await res.json()).error).toContain("no native queue");
  });
});
