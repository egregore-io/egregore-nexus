import { describe, expect, it, vi } from "vitest";
import { spawn } from "node:child_process";
import { createClient, type Client } from "@libsql/client";

import type { RunDeps } from "@server/agui/run";
import { initSchema } from "@server/conversation/store";
import { registerHuman } from "@server/identity/human";
import type { CommandIntentSender } from "@server/api/http";
import { localOperatorCaller } from "@server/auth/webAuthMode";
import { makeRunWithHuman } from "./agui";

vi.mock("node:child_process", async (importOriginal) => {
  const actual = await importOriginal<typeof import("node:child_process")>();
  return {
    ...actual,
    spawn: vi.fn(() => {
      throw new Error("CLI spawn should not be used by AG-UI route wiring");
    }),
  };
});

async function makeWebDb(): Promise<Client> {
  const db = createClient({ url: ":memory:" });
  await initSchema(db);
  return db;
}

function makeCommandMock(): CommandIntentSender {
  return {
    submit: vi.fn(async (_kind, request) => ({
      ok: true,
      sessionId: "sess_agui_human",
      name: (request as { name?: string })?.name ?? "unknown",
      token: "t",
    })) as CommandIntentSender["submit"],
  };
}

describe("/api/agui route wiring", () => {
  it("uses command ingress for the default human Message Post sender", async () => {
    const webDb = await makeWebDb();
    const commands = makeCommandMock();
    let idSeq = 0;
    const { cookieToken } = await registerHuman(
      { name: "alice", password: "pw" },
      {
        db: webDb,
        commands,
        genId: () => `id_${++idSeq}`,
        now: () => Date.now(),
      },
    );

    const ipcCalls: Array<{ kind: string; request: unknown; caller: unknown }> = [];
    const handleRun = vi.fn(async (_request: Request, deps?: RunDeps) => {
      await deps?.sendMessage?.({
        to: { verb: "post", thread: "backend" },
        body: "hello from agui",
      });
      return new Response("ok", { status: 200 });
    });
    const runWithHuman = makeRunWithHuman({
      db: async () => webDb,
      commandIngress: {
        daemonBootId: async () => "boot_agui_human",
        daemonCommand: async (kind, request, caller) => {
          ipcCalls.push({ kind, request, caller });
          if (kind === "identity.register") {
            return { sessionId: "sess_agui_human", agentId: "a_agui_human" };
          }
          return { messageId: "m_agui", fanout: 1 };
        },
      },
      handleRun,
    });

    const request = new Request("http://localhost/api/agui?thread=backend", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        cookie: `nexus_human=${cookieToken}`,
      },
      body: JSON.stringify({ messages: [] }),
    });

    const response = await runWithHuman(request);

    expect(response.status).toBe(200);
    expect(handleRun).toHaveBeenCalledOnce();
    expect(spawn).not.toHaveBeenCalled();
    const sendCall = ipcCalls.find((c) => c.kind === "message.post.send");
    expect(sendCall).toBeDefined();
    expect(sendCall?.caller).toMatchObject({
      project: "default",
      name: "alice",
      sessionId: "sess_agui_human",
      runtimeId: "sess_agui_human",
      kind: "human",
      locality: "local",
      tier: "admin",
    });
    expect(sendCall?.caller).not.toHaveProperty("agentId");
    expect(sendCall?.request).toEqual({
      to: { verb: "post", thread: "backend" },
      body: "hello from agui",
    });
  });

  it("fails closed on unauthenticated local-mode AG-UI sends (401) and stamps daemon-verified local operator", async () => {
    const webDb = await makeWebDb();
    const ipcCalls: Array<{ kind: string; request: unknown; caller: unknown }> = [];
    const handleRun = vi.fn(async (_request: Request, deps?: RunDeps) => {
      await deps?.sendMessage?.({
        to: { verb: "post", thread: "backend" },
        body: "hello from local agui",
      });
      return new Response("ok", { status: 200 });
    });
    const runWithHuman = makeRunWithHuman({
      db: async () => webDb,
      commandIngress: {
        daemonCommand: async (kind, request, caller) => {
          ipcCalls.push({ kind, request, caller });
          return { messageId: "m_agui", fanout: 1 };
        },
      },
      handleRun,
      authMode: "local",
      verifyLocalOperatorToken: async (tok) => tok === "nx_op_agui_test",
    });

    const unauthRes = await runWithHuman(
      new Request("http://localhost/api/agui?thread=backend", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ messages: [] }),
      }),
    );
    expect(unauthRes.status).toBe(401);

    const request = new Request("http://localhost/api/agui?thread=backend", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        "x-nexus-operator-token": "nx_op_agui_test",
      },
      body: JSON.stringify({ messages: [] }),
    });

    const response = await runWithHuman(request);
    const local = localOperatorCaller();

    expect(response.status).toBe(200);
    expect(ipcCalls).toHaveLength(1);
    expect(ipcCalls[0]).toMatchObject({
      kind: "message.post.send",
      caller: {
        project: "default",
        name: local.name,
        sessionId: "local-operator",
        runtimeId: "local-operator",
        kind: "human",
        locality: "local",
        tier: "admin",
      },
    });
    expect(ipcCalls[0]?.caller).not.toHaveProperty("clientKey");
  });

  it("rejects remote-mode AG-UI sends without a login", async () => {
    const webDb = await makeWebDb();
    const handleRun = vi.fn(async () => new Response("ok", { status: 200 }));
    const runWithHuman = makeRunWithHuman({
      db: async () => webDb,
      handleRun,
      authMode: "remote",
    });

    const request = new Request("http://localhost/api/agui?thread=backend", {
      method: "POST",
      headers: {
        "content-type": "application/json",
        host: "localhost:5173",
        "x-forwarded-for": "127.0.0.1",
      },
      body: JSON.stringify({ messages: [] }),
    });

    const response = await runWithHuman(request);

    expect(response.status).toBe(401);
    expect(handleRun).not.toHaveBeenCalled();
  });
});
