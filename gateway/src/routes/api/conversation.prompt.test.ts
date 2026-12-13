// @vitest-environment node
import { chmod, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createClient, type Client } from "@libsql/client";
import { describe, expect, it, vi } from "vitest";
import { migrateGatewayStore } from "@server/store/migrations";
import { createGatewayStore } from "@server/store/client";
import { createGatewayHookService } from "@server/hooks/service";
import { LocalCommandRunner } from "@server/hooks/localCommandRunner";
import { verifyHookExecution } from "@server/hooks/signing";
import { DaemonIpcError } from "@server/daemon/ipc";
import { issueBearerToken } from "@server/identity/bearer";
import { Kind, Tier, type HookMessage } from "@shared/types";
import { makeDispatch } from "./v1/$";

import { localOperatorCaller } from "@server/auth/webAuthMode";
import { handleConversationPromptPost } from "./conversation.prompt";
import { handleConversationSteerPost } from "./conversation.steer";
import { handleConversationInterruptPost } from "./conversation.interrupt";

describe.each([
  ["prompt", handleConversationPromptPost],
  ["steer", handleConversationSteerPost],
  ["interrupt", handleConversationInterruptPost],
] as const)("exact HTTP %s", (kind, handle) => {
    const request = (extra: Record<string, unknown>) =>
    new Request(`http://localhost/api/conversation/${kind}`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        "x-nexus-operator-token": "nx_op_conv_prompt",
      },
      body: JSON.stringify({
        name: "target",
        agentId: "a_target",
        text: "input",
        ...extra,
      }),
    });

  it.each([null, [], "invalid", 3])(
    "rejects non-object JSON without effects: %j",
    async (body) => {
      const db = await makeCommandDb();
      try {
        const response = await handle(
          new Request(`http://localhost/api/conversation/${kind}`, {
            method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(body),
    }), {
      env: { NEXUS_WEB_AUTH_MODE: "local" },
      commandIngress: { db, timeoutMs: 0 },
    });
    expect(response.status).toBe(400);
    expect(
          (await db.execute("SELECT * FROM command_intents")).rows).toHaveLength(0);
      } finally {
        db.close();
  }
    },
  );

  it.each([
    { expectedSessionId: null },
    { expectedSessionId: "" },
    { expectedSessionId: "  " },
      { expectedSessionId: {} },
    { expectedSessionId: "s_target", agentId: undefined },
    { expectedSessionId: "s_target", agentId: " " },
  ])("rejects malformed exact identity before effects: %j", async (extra) => {
    const db = await makeCommandDb();
    try {
      const response = await handle(request(extra),
      {
        env: { NEXUS_WEB_AUTH_MODE: "local" },
        commandIngress: {
          db, timeoutMs: 0 },
      },
    );

    expect(response.status).toBe(400);
      expect(
        (await db.execute("SELECT * FROM command_intents")).rows,
      ).toHaveLength(0);
    } finally {
      db.close();
    }
  });

  it.each(["s_target", "s_foreign", undefined])(
    "carries the selector and checks actual response session %s", async (actualSession) => {
    const calls: Array<{ kind: string; request: unknown }> = [];
    const response = await handle(
        request({ expectedSessionId: "s_target" }),
        {
          env: { NEXUS_WEB_AUTH_MODE: "local" },
          verifyLocalOperatorToken: async (tok: string) => tok === "nx_op_conv_prompt",
      commandIngress: {
            nexusHome: `/tmp/exact-http-${kind}-${actualSession}`,
            daemonBootId: async () => "boot_exact",
            daemonCommand: async (command, params) => {
              if (command === "identity.register")
                return { sessionId: "s_operator" };
              calls.push({ kind: command, request: params });
              return {
                accepted: true,
                delivered: true,
                sessionId: actualSession,
              };
            },
            daemonEnqueue: async (command, params) => {
              calls.push({ kind: command, request: params });
              return {
                commandId: "cmd_exact",
                status: "pending",
                createdAt: 1,
                revision: 1,
                seq: 1,
                sessionId: actualSession,
              };
            },
          },
        },
      );
      expect(calls).toEqual([
        {
          kind: `harness.${kind}`,
          request: expect.objectContaining({
            agentId: "a_target",
            expectedSessionId: "s_target",
          }),
        },
      ]);
      expect(response.status).toBe(actualSession === "s_target" ? 201 : 502);
      const body = await response.json();
      if (actualSession === "s_target")
        expect(body.receipt ?? body.result).toMatchObject({
          sessionId: "s_target",
        });
      else
        expect(body).toMatchObject({
          error: expect.stringMatching(/session/i),
        });
    },
  );
});

const COMMAND_DDL = `
CREATE TABLE IF NOT EXISTS command_intents (
  command_id        TEXT PRIMARY KEY,
        kind              TEXT NOT NULL,
  status            TEXT NOT NULL,
  project           TEXT NOT NULL,
  caller_name       TEXT NOT NULL,
  caller_session_id TEXT,
  caller_agent_id   TEXT,
  caller_runtime_id TEXT,
  caller_client_key TEXT,
  caller_principal_id TEXT,
  caller_kind       TEXT,
  caller_tier       TEXT,
  idempotency_key   TEXT,
  request_json      TEXT NOT NULL,
  result_json       TEXT,
  error_json        TEXT,
  attempts          INTEGER NOT NULL DEFAULT 0,
  revision          INTEGER NOT NULL DEFAULT 1,
  created_at        INTEGER NOT NULL,
  claimed_at        INTEGER,
  started_at        INTEGER,
  lease_until       INTEGER,
  completed_at      INTEGER
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_command_intents_idempotency_scope
  ON command_intents(project, kind, COALESCE(caller_client_key, caller_session_id, caller_name), idempotency_key)
  WHERE idempotency_key IS NOT NULL;
CREATE TABLE IF NOT EXISTS command_intent_events (
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  project TEXT NOT NULL,
  session_id TEXT,
  command_id TEXT NOT NULL,
  client_message_id TEXT,
  state TEXT NOT NULL,
  mode TEXT NOT NULL,
  revision INTEGER NOT NULL,
  created_at INTEGER NOT NULL
);
`;

async function makeCommandDb(): Promise<Client> {
  const db = createClient({ url: ":memory:" });
  await db.executeMultiple(COMMAND_DDL);
  return db;
}

describe("POST /api/conversation/prompt", () => {
  it("keeps the existing durable prompt receipt for an explicitly headless target", async () => {
    const db = await makeCommandDb();
    const canonical = createClient({ url: ":memory:" });
    try {
      await migrateGatewayStore(canonical);
      await canonical.batch([
        `INSERT INTO identities(agent_id,name,role,tier,metadata_json,updated_at) VALUES ('a_target','target','default','agent','{}',1)`,
        `INSERT INTO runtime_descriptors(runtime_id,agent_id,session_id,harness,mode,status,updated_at)
         VALUES ('s_target','a_target','s_target','codex','headless','online',1)`,
      ], "write");
      const dispatchAcp = vi.fn(async () => Response.json({}, { status: 400 }));
      const response = await handleConversationPromptPost(new Request("http://localhost/api/conversation/prompt", {
        method: "POST", headers: { "content-type": "application/json", "x-nexus-operator-token": "nx_op_conv_prompt" },
        body: JSON.stringify({ name: "target", text: "/model old" }),
      }), { env: { NEXUS_WEB_AUTH_MODE: "local" }, verifyLocalOperatorToken: async (tok) => tok === "nx_op_conv_prompt", getWriteDb: async () => db,
        canonicalDb: () => canonical, dispatchAcp, commandIngress: { db } });
      expect(response.status).toBe(201);
      expect(dispatchAcp).not.toHaveBeenCalled();
      expect((await response.json()).receipt.state).toBe("queued");
    } finally { db.close(); canonical.close(); }
  });

  it("routes typed model switches through exact configuration authority before prompt enqueue", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await migrateGatewayStore(db);
      await db.batch([
        `INSERT INTO identities (agent_id,name,role,tier,metadata_json,updated_at)
         VALUES ('a_target','target','default','agent','{"ownerAgentId":"a_owner"}',1)`,
        `INSERT INTO runtime_descriptors (runtime_id,agent_id,session_id,harness,mode,status,updated_at)
         VALUES ('s_target','a_target','s_target','codex','headed','online',1)`,
      ], "write");
      const modelSwitch = { requested: { modelId: "provider/exact-id" }, sent: null, confirmed: null };
      const call = vi.fn(async () => ({ modelSwitch }));
      const dispatchAcp = makeDispatch({ db: async () => db, canonicalDb: () => db, authMode: "remote",
        sessionAcp: { state: vi.fn(), call } });
      const daemonEnqueue = vi.fn();
      const send = (text: string, bearer: string, expectedSessionId: string | undefined = "s_target") =>
        handleConversationPromptPost(new Request("http://localhost/api/conversation/prompt", {
          method: "POST", headers: { authorization: `Bearer ${bearer}`, "content-type": "application/json" },
          body: JSON.stringify({ name: "target", agentId: "a_target", expectedSessionId, text, clientMessageId: "client" }),
        }), { env: { NEXUS_WEB_AUTH_MODE: "remote" }, commandIngress: { db, daemonEnqueue }, dispatchAcp, getWriteDb: async () => db, canonicalDb: () => db });
      async function token(agentId: string, scopes: string[]) {
        return (await issueBearerToken({ actor: { name: agentId, agentId, project: "default", kind: Kind.Agent,
          tier: Tier.Agent, scopes, credentialFacet: "machine" }, scopes }, { db, now: Date.now })).accessToken;
      }
      const owner = await token("a_owner", ["agent:read", "agent:configure"]);
      expect((await send("/model provider/exact-id", "expired")).status).toBe(401);
      expect((await send("/model provider/exact-id", await token("a_owner", ["message:send"]))).status).toBe(403);
      expect((await send("/model provider/exact-id", await token("a_peer", ["agent:configure"]))).status).toBe(403);
      expect((await send("/model provider/exact-id", owner, "s_stale")).status).toBe(404);
      for (const text of ["/model", "/model a b", "/model ok\n/prompt"]) expect((await send(text, owner)).status).toBe(400);
      expect(call).not.toHaveBeenCalled();
      const response = await send("  /model provider/exact-id", owner);
      expect(response.status).toBe(200);
      expect(await response.json()).toEqual({ ok: true, sessionId: "s_target", modelSwitch });
      expect(call).toHaveBeenCalledExactlyOnceWith({ agentId: "a_target", sessionId: "s_target" },
        "_nexus/session/queue_model_switch", { sessionId: "s_target", modelId: "provider/exact-id" },
        expect.objectContaining({ agentId: "a_owner" }), expect.any(AbortSignal));
      const legacy = new Request("http://localhost/api/conversation/prompt", {
        method: "POST", headers: { authorization: `Bearer ${owner}`, "content-type": "application/json" },
        body: JSON.stringify({ name: "target", text: "/model provider/exact-id" }),
      });
      const deps = { env: { NEXUS_WEB_AUTH_MODE: "remote" }, getWriteDb: async () => db,
        canonicalDb: () => db, commandIngress: { db, daemonEnqueue }, dispatchAcp };
      expect((await handleConversationPromptPost(legacy.clone(), deps)).status).toBe(200);
      expect(call).toHaveBeenCalledTimes(2);
      await db.execute(`INSERT INTO identities (agent_id,name,role,tier,metadata_json,updated_at)
        VALUES ('a_ambiguous','target','default','agent','{}',1)`);
      expect((await handleConversationPromptPost(legacy, deps)).ok).toBe(false);
      expect(call).toHaveBeenCalledTimes(2);
      call.mockRejectedValueOnce(new DaemonIpcError("older daemon has no model control", -32601));
      expect((await send("/model provider/exact-id", owner)).status).toBe(400);
      call.mockRejectedValueOnce(new Error("connection lost"));
      expect((await send("/model provider/exact-id", owner)).status).toBe(503);
      expect(call).toHaveBeenCalledTimes(4);
      const csrf = new Request("http://localhost/api/conversation/prompt", { method: "POST",
        headers: { authorization: `Bearer ${owner}`, cookie: "nexus_human=present", "content-type": "application/json" },
        body: JSON.stringify({ agentId: "a_target", expectedSessionId: "s_target", text: "/model new" }),
      });
      expect((await handleConversationPromptPost(csrf, deps)).status).toBe(403);
      expect(call).toHaveBeenCalledTimes(4);
      expect(daemonEnqueue).not.toHaveBeenCalled();
    } finally { db.close(); }
  });

  it.each([
    { delivery: "auto" },
    { modelSelection: { modelId: "target-model", expectedSessionId: "s_target" } },
  ])("rejects unsupported delivery options instead of silently downgrading: %j", async (options) => {
    const db = await makeCommandDb();
    const response = await handleConversationPromptPost(new Request("http://localhost/api/conversation/prompt", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ agentId: "a_target", name: "target", text: "keep my intent", clientMessageId: "cm_options", ...options }),
    }), {
      env: { NEXUS_WEB_AUTH_MODE: "local" },
      commandIngress: { db, genCommandId: () => "cmd_options", now: () => 1_000 },
    });
    expect(response.status).toBe(400);
    expect(await response.json()).toMatchObject({ error: expect.stringContaining("not supported") });
    expect((await db.execute("SELECT * FROM command_intents")).rows).toHaveLength(0);
    db.close();
  });

  it("returns a stable durable queued receipt without claiming delivery", async () => {
    const db = await makeCommandDb();

    const res = await handleConversationPromptPost(
      new Request("http://localhost/api/conversation/prompt", {
        method: "POST",
        headers: { "content-type": "application/json", "x-nexus-operator-token": "nx_op_conv_prompt" },
        body: JSON.stringify({ name: "ellie", text: "hello" }),
      }),
      {
        env: { NEXUS_WEB_AUTH_MODE: "local" },
        verifyLocalOperatorToken: async (tok) => tok === "nx_op_conv_prompt",
        commandIngress: {
          db,
          genCommandId: () => "cmd_prompt_claimed",
          now: () => 1_000,
        },
      },
    );

    expect(res.status).toBe(201);
    await expect(res.json()).resolves.toEqual({
      ok: true,
      receipt: {
        commandId: "cmd_prompt_claimed",
        state: "queued",
        revision: 1,
        seq: 0,
      },
    });

    const rows = await db.execute("SELECT * FROM command_intents");
    const local = localOperatorCaller();
    expect(rows.rows).toHaveLength(1);
    expect(rows.rows[0]).toMatchObject({
      command_id: "cmd_prompt_claimed",
      kind: "harness.prompt",
      status: "pending",
      caller_name: local.name,
      caller_session_id: "local-operator",
    });
  });

  it("acknowledges a durably queued prompt even while it remains unclaimed", async () => {
    const db = await makeCommandDb();
    const clock = [1_000, 2_000];

    const res = await handleConversationPromptPost(
      new Request("http://localhost/api/conversation/prompt", {
        method: "POST",
        headers: { "content-type": "application/json", "x-nexus-operator-token": "nx_op_conv_prompt" },
        body: JSON.stringify({ name: "ellie", text: "hello" }),
      }),
      {
        env: { NEXUS_WEB_AUTH_MODE: "local" },
        verifyLocalOperatorToken: async (tok) => tok === "nx_op_conv_prompt",
        commandIngress: {
          db,
          genCommandId: () => "cmd_prompt_pending",
          timeoutMs: 50,
          now: () => clock.shift() ?? 2_000,
        },
      },
    );

    expect(res.status).toBe(201);
    await expect(res.json()).resolves.toEqual({
      ok: true,
      receipt: {
        commandId: "cmd_prompt_pending",
        state: "queued",
        revision: 1,
        seq: 0,
      },
    });

    const rows = await db.execute("SELECT status FROM command_intents");
    expect(rows.rows).toEqual([{ status: "pending" }]);
  });

  it("uses clientMessageId as the durable idempotency key", async () => {
    const db = await makeCommandDb();
    const ids = ["cmd_prompt_first", "cmd_prompt_retry"];
    const request = () =>
      new Request("http://localhost/api/conversation/prompt", {
        method: "POST",
        headers: { "content-type": "application/json", "x-nexus-operator-token": "nx_op_conv_prompt" },
        body: JSON.stringify({
          name: "ellie",
          text: "queued once",
          clientMessageId: "cm_prompt_1",
        }),
      });
    const deps = {
      env: { NEXUS_WEB_AUTH_MODE: "local" },
      verifyLocalOperatorToken: async (tok: string) => tok === "nx_op_conv_prompt",
      commandIngress: {
        db,
        genCommandId: () => ids.shift() ?? "cmd_prompt_extra",
      },
    };

    const first = await handleConversationPromptPost(request(), deps);
    await db.execute(
      "UPDATE command_intents SET kind = 'harness.steer' WHERE command_id = 'cmd_prompt_first'",
    );
    const retry = await handleConversationPromptPost(request(), deps);

    expect(first.status).toBe(201);
    expect(retry.status).toBe(201);
    const rows = await db.execute(
      "SELECT command_id, kind, idempotency_key, status FROM command_intents",
    );
    expect(rows.rows).toEqual([
      {
        command_id: "cmd_prompt_first",
        kind: "harness.steer",
        idempotency_key: "cm_prompt_1",
        status: "pending",
      },
    ]);
  });

  it("preserves stable agentId in the queued prompt request", async () => {
    const db = await makeCommandDb();
    const clock = [1_000, 1_000, 2_000];

    const res = await handleConversationPromptPost(
      new Request("http://localhost/api/conversation/prompt", {
        method: "POST",
        headers: { "content-type": "application/json", "x-nexus-operator-token": "nx_op_conv_prompt" },
        body: JSON.stringify({ agentId: "a_ellie", text: "hello" }),
      }),
      {
        env: { NEXUS_WEB_AUTH_MODE: "local" },
        verifyLocalOperatorToken: async (tok) => tok === "nx_op_conv_prompt",
        commandIngress: {
          db,
          genCommandId: () => "cmd_prompt_id",
          timeoutMs: 50,
          pollIntervalMs: 1,
          now: () => clock.shift() ?? 2_000,
          sleep: async () => {
            await db.execute({
              sql:
                "UPDATE command_intents SET status = 'claimed', claimed_at = ?, " +
                "lease_until = ? WHERE command_id = ?",
              args: [1_010, 61_010, "cmd_prompt_id"],
            });
          },
        },
      },
    );

    expect(res.status).toBe(201);
    const rows = await db.execute("SELECT request_json FROM command_intents");
    expect(JSON.parse(String(rows.rows[0]!.request_json))).toEqual({
      name: "a_ellie",
      agentId: "a_ellie",
      text: "hello",
    });
  });

  it("does not infer agentId from an a_-prefixed name", async () => {
    const db = await makeCommandDb();

    const res = await handleConversationPromptPost(
      new Request("http://localhost/api/conversation/prompt", {
        method: "POST",
        headers: { "content-type": "application/json", "x-nexus-operator-token": "nx_op_conv_prompt" },
        body: JSON.stringify({ name: "a_team", text: "hello by name" }),
      }),
      {
        env: { NEXUS_WEB_AUTH_MODE: "local" },
        verifyLocalOperatorToken: async (tok) => tok === "nx_op_conv_prompt",
        commandIngress: {
          db,
          genCommandId: () => "cmd_prompt_prefixed_name",
        },
      },
    );

    expect(res.status).toBe(201);
    const rows = await db.execute("SELECT request_json FROM command_intents");
    expect(JSON.parse(String(rows.rows[0]!.request_json))).toEqual({
      name: "a_team",
      text: "hello by name",
    });
  });

  it("rejects non-object prompt metadata with 400", async () => {
    const db = await makeCommandDb();
    try {
      for (const bad of ["voice", 42, ["voice"], null]) {
        const res = await handleConversationPromptPost(
          new Request("http://localhost/api/conversation/prompt", {
            method: "POST",
            headers: {
              "content-type": "application/json",
              "x-nexus-operator-token": "nx_op_conv_prompt",
            },
            body: JSON.stringify({ name: "target", text: "hello", metadata: bad }),
          }),
          {
            env: { NEXUS_WEB_AUTH_MODE: "local" },
            verifyLocalOperatorToken: async (tok) => tok === "nx_op_conv_prompt",
            commandIngress: { db },
          },
        );
        expect(res.status).toBe(400);
      }
    } finally {
      db.close();
    }
  });

  it("runs before_send hook stage on prompts with metadata and enqueues the altered text", async () => {
    const db = await makeCommandDb();
    try {
      const seen: Array<{ body: string; metadata: Record<string, unknown> }> = [];
      const evaluateBeforeSend = vi.fn(async (message: HookMessage) => {
        const meta = message.metadata ?? {};
        seen.push({ body: message.body, metadata: meta });
        if (meta.origin === "voice") {
          return {
            action: "continue" as const,
            message: { ...message, body: "Make it 24 on Nexus." },
            executedBy: [
              {
                hookId: "voice-cleanup",
                entrypoint: "voiceCleanupBeforeSend",
                runtime: "node",
                artifactDigest: "sha256:test",
                invocationId: "hi_prompt_1",
                outcome: "completed",
                attestation: { algorithm: "ed25519" },
              },
            ],
          };
        }
        return { action: "continue" as const, message, executedBy: [] };
      });

      const voiceRes = await handleConversationPromptPost(
        new Request("http://localhost/api/conversation/prompt", {
          method: "POST",
          headers: {
            "content-type": "application/json",
            "x-nexus-operator-token": "nx_op_conv_prompt",
          },
          body: JSON.stringify({
            name: "vector",
            text: "um make it 42 sorry 24 on nexus",
            metadata: {
              origin: "voice",
              voiceContext: { before: "Nexus: ", selection: "", after: "", cue: "sorry" },
            },
          }),
        }),
        {
          env: { NEXUS_WEB_AUTH_MODE: "local" },
          verifyLocalOperatorToken: async (tok) => tok === "nx_op_conv_prompt",
          commandIngress: { db, genCommandId: () => "cmd_voice_1" },
          evaluateBeforeSend,
        },
      );

      expect(voiceRes.status).toBe(201);
      const voicePayload = await voiceRes.json();
      expect(voicePayload.receipt.executedBy).toHaveLength(1);
      expect(voicePayload.receipt.executedBy[0].hookId).toBe("voice-cleanup");
      expect(seen).toEqual([
        {
          body: "um make it 42 sorry 24 on nexus",
          metadata: {
            origin: "voice",
            voiceContext: { before: "Nexus: ", selection: "", after: "", cue: "sorry" },
          },
        },
      ]);

      const rows = await db.execute("SELECT request_json FROM command_intents WHERE command_id = 'cmd_voice_1'");
      expect(JSON.parse(String(rows.rows[0]!.request_json))).toEqual({
        name: "vector",
        text: "Make it 24 on Nexus.",
      });

      // Hook rejection returns 403 and enqueues nothing.
      const rejectRes = await handleConversationPromptPost(
        new Request("http://localhost/api/conversation/prompt", {
          method: "POST",
          headers: {
            "content-type": "application/json",
            "x-nexus-operator-token": "nx_op_conv_prompt",
          },
          body: JSON.stringify({ name: "vector", text: "blocked text" }),
        }),
        {
          env: { NEXUS_WEB_AUTH_MODE: "local" },
          verifyLocalOperatorToken: async (tok) => tok === "nx_op_conv_prompt",
          commandIngress: { db, genCommandId: () => "cmd_rejected_1" },
          evaluateBeforeSend: async (message: HookMessage) => ({
            action: "reject" as const,
            message,
            executedBy: [],
          }),
        },
      );
      expect(rejectRes.status).toBe(403);
      const rejectedRows = await db.execute("SELECT command_id FROM command_intents WHERE command_id = 'cmd_rejected_1'");
      expect(rejectedRows.rows).toHaveLength(0);
    } finally {
      db.close();
    }
  });

  it("executes the userland voice-cleanup hook end-to-end on POST /api/conversation/prompt with Ed25519 receipt", async () => {
    const db = await makeCommandDb();
    const root = await mkdtemp(join(tmpdir(), "nexus-prompt-voice-e2e-"));
    const hookDb = await createGatewayStore({ url: `file:${join(root, "hooks.db")}` });
    const stubBin = join(root, "fake-codex");
    let stubCalls = 0;
    const markerFile = join(root, "calls.log");
    await writeFile(
      stubBin,
      `#!${process.execPath}
const fs = require("node:fs");
fs.appendFileSync(${JSON.stringify(markerFile)}, "called\\n");
let stdin = "";
process.stdin.setEncoding("utf8");
process.stdin.on("data", (c) => { stdin += c; });
process.stdin.on("end", () => {
  console.log(JSON.stringify({ type: "thread.started", thread_id: "t_e2e" }));
  console.log(JSON.stringify({ type: "turn.started" }));
  console.log(JSON.stringify({ type: "item.completed", item: { type: "agent_message", text: "Make it 24 on Nexus, please." } }));
  console.log(JSON.stringify({ type: "turn.completed" }));
});
`,
      "utf8",
    );
    await chmod(stubBin, 0o755);

    const hooksDirectory = resolve(process.cwd(), "../examples/hooks/voice-cleanup");
    const service = await createGatewayHookService({
      db: hookDb,
      nexusHome: root,
      hooksDirectory,
      runner: new LocalCommandRunner({
        environment: {
          ...process.env,
          VOICE_CLEANUP_CODEX_BIN: stubBin,
        },
      }),
    });

    try {
      const evaluateBeforeSend = (message: HookMessage, evalId: string) =>
        service.evaluateBeforeSend(message, evalId);

      // 1. Voice-origin prompt is cleaned before enqueue and carries a verified Ed25519 receipt.
      const voiceRes = await handleConversationPromptPost(
        new Request("http://localhost/api/conversation/prompt", {
          method: "POST",
          headers: {
            "content-type": "application/json",
            "x-nexus-operator-token": "nx_op_conv_prompt",
          },
          body: JSON.stringify({
            name: "vector",
            text: "um make it 42 sorry 24 on nexus please",
            metadata: {
              origin: "voice",
              voiceContext: { before: "Nexus: ", selection: "", after: "", cue: "sorry" },
            },
          }),
        }),
        {
          env: { NEXUS_WEB_AUTH_MODE: "local" },
          verifyLocalOperatorToken: async (tok) => tok === "nx_op_conv_prompt",
          commandIngress: { db, genCommandId: () => "cmd_voice_e2e" },
          evaluateBeforeSend,
        },
      );
      expect(voiceRes.status).toBe(201);
      const voiceBody = await voiceRes.json();
      expect(voiceBody.receipt.executedBy).toHaveLength(1);
      expect(voiceBody.receipt.executedBy[0].hookId).toBe("voice-cleanup");
      expect(
        verifyHookExecution(voiceBody.receipt.executedBy[0], "before_send", service.signer.publicKey),
      ).toBe(true);

      const voiceRow = await db.execute("SELECT request_json FROM command_intents WHERE command_id = 'cmd_voice_e2e'");
      expect(JSON.parse(String(voiceRow.rows[0]!.request_json))).toEqual({
        name: "vector",
        text: "Make it 24 on Nexus, please.",
      });

      // 2. Non-voice prompt passes through untouched with zero codex invocations.
      const typedRes = await handleConversationPromptPost(
        new Request("http://localhost/api/conversation/prompt", {
          method: "POST",
          headers: {
            "content-type": "application/json",
            "x-nexus-operator-token": "nx_op_conv_prompt",
          },
          body: JSON.stringify({
            name: "vector",
            text: "um keep typed text verbatim",
          }),
        }),
        {
          env: { NEXUS_WEB_AUTH_MODE: "local" },
          verifyLocalOperatorToken: async (tok) => tok === "nx_op_conv_prompt",
          commandIngress: { db, genCommandId: () => "cmd_typed_e2e" },
          evaluateBeforeSend,
        },
      );
      expect(typedRes.status).toBe(201);
      const typedRow = await db.execute("SELECT request_json FROM command_intents WHERE command_id = 'cmd_typed_e2e'");
      expect(JSON.parse(String(typedRow.rows[0]!.request_json))).toEqual({
        name: "vector",
        text: "um keep typed text verbatim",
      });

      const { readFile } = await import("node:fs/promises");
      const callsText = await readFile(markerFile, "utf8");
      stubCalls = callsText.trim().split("\n").filter(Boolean).length;
      expect(stubCalls).toBe(1);
    } finally {
      await service.close();
      hookDb.close();
      db.close();
      await rm(root, { recursive: true, force: true });
    }
  });
});
