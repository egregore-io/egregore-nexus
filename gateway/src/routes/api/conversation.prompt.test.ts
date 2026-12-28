// @vitest-environment node
import { chmod, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createClient, type Client } from "@libsql/client";
import { describe, expect, it, vi } from "vitest";
import { migrateGatewayStore } from "@server/store/migrations";
import { applyGatewayDurableTestSchema, seedTestIdentity, seedTestRuntime } from "@server/store/tests/durableTestSchema";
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
    const canonical = createClient({ url: ":memory:" });
    try {
      await migrateGatewayStore(canonical);
      await applyGatewayDurableTestSchema(canonical);
      await seedTestIdentity(canonical, { agentId: "a_target", name: "target", role: "default", tier: "agent" });
      await seedTestRuntime(canonical, { runtimeId: "s_target", agentId: "a_target", sessionId: "s_target", harness: "codex", mode: "headless", status: "online" });
      const dispatchAcp = vi.fn(async () => Response.json({}, { status: 400 }));
      const daemonEnqueue = vi.fn(async (_kind, _req, _caller, opts) => ({
        commandId: opts.commandId,
        status: "pending",
        createdAt: 1_000,
        revision: 1,
        seq: 0,
      }));
      const response = await handleConversationPromptPost(new Request("http://localhost/api/conversation/prompt", {
        method: "POST", headers: { "content-type": "application/json", "x-nexus-operator-token": "nx_op_conv_prompt" },
        body: JSON.stringify({ name: "target", text: "/model old" }),
      }), { env: { NEXUS_WEB_AUTH_MODE: "local" }, verifyLocalOperatorToken: async (tok) => tok === "nx_op_conv_prompt",
        canonicalDb: () => canonical, dispatchAcp, commandIngress: { daemonEnqueue } });
      expect(response.status).toBe(201);
      expect(dispatchAcp).not.toHaveBeenCalled();
      expect(daemonEnqueue).toHaveBeenCalledOnce();
      expect((await response.json()).receipt.state).toBe("queued");
    } finally { canonical.close(); }
  });

  it("routes typed model switches through exact configuration authority before prompt enqueue", async () => {
    const db = createClient({ url: ":memory:" });
    try {
      await migrateGatewayStore(db);
      await applyGatewayDurableTestSchema(db);
      await seedTestIdentity(db, { agentId: "a_target", name: "target", role: "default", tier: "agent", metadataJson: '{"ownerAgentId":"a_owner"}' });
      await seedTestRuntime(db, { runtimeId: "s_target", agentId: "a_target", sessionId: "s_target", harness: "codex", mode: "headed", status: "online" });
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
      await seedTestIdentity(db, { agentId: "a_ambiguous", name: "target", role: "default", tier: "agent" });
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
    const calls: Array<{ kind: string; request: unknown; caller: unknown; options: unknown }> = [];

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
          genCommandId: () => "cmd_prompt_claimed",
          now: () => 1_000,
          daemonEnqueue: async (kind, request, caller, options) => {
            calls.push({ kind, request, caller, options });
            return {
              commandId: options.commandId,
              status: "pending",
              createdAt: 1_000,
              revision: 1,
              seq: 0,
            };
          },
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

    const local = localOperatorCaller();
    expect(calls).toHaveLength(1);
    expect(calls[0]).toMatchObject({
      kind: "harness.prompt",
      caller: {
        name: local.name,
        sessionId: "local-operator",
      },
      options: {
        commandId: "cmd_prompt_claimed",
      },
    });
  });

  it("acknowledges a durably queued prompt even while it remains unclaimed", async () => {
    const daemonEnqueue = vi.fn(async (_kind, _req, _caller, options) => ({
      commandId: options.commandId,
      status: "pending",
      createdAt: 1_000,
      revision: 1,
      seq: 0,
    }));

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
          genCommandId: () => "cmd_prompt_pending",
          timeoutMs: 50,
          daemonEnqueue,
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
    expect(daemonEnqueue).toHaveBeenCalledOnce();
  });

  it("uses clientMessageId as the durable idempotency key", async () => {
    const ingressDb = createClient({ url: ":memory:" });
    await migrateGatewayStore(ingressDb);
    await applyGatewayDurableTestSchema(ingressDb);
    const ids = ["cmd_prompt_first", "cmd_prompt_retry"];
    const calls: Array<{ commandId?: string; idempotencyKey?: string }> = [];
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
        ingressDb,
        genCommandId: () => ids.shift() ?? "cmd_prompt_extra",
        daemonEnqueue: async (_kind: string, _req: unknown, _caller: unknown, options: { commandId?: string; idempotencyKey?: string }) => {
          calls.push({ commandId: options.commandId, idempotencyKey: options.idempotencyKey });
          return {
            commandId: options.commandId ?? "cmd_prompt_first",
            status: "pending",
            createdAt: 1_000,
            revision: 1,
            seq: 1,
          };
        },
      },
    };

    try {
      const first = await handleConversationPromptPost(request(), deps);
      const retry = await handleConversationPromptPost(request(), deps);

      expect(first.status).toBe(201);
      expect(retry.status).toBe(201);
      expect(calls).toEqual([
        { commandId: "cmd_prompt_first", idempotencyKey: "cm_prompt_1" },
      ]);
      expect(await retry.json()).toMatchObject({
        ok: true,
        receipt: { commandId: "cmd_prompt_first" },
      });
    } finally {
      ingressDb.close();
    }
  });

  it("preserves stable agentId in the queued prompt request", async () => {
    const seen: unknown[] = [];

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
          genCommandId: () => "cmd_prompt_id",
          timeoutMs: 50,
          daemonEnqueue: async (_kind, request, _caller, options) => {
            seen.push(request);
            return {
              commandId: options.commandId,
              status: "pending",
              createdAt: 1_000,
              revision: 1,
              seq: 0,
            };
          },
        },
      },
    );

    expect(res.status).toBe(201);
    expect(seen).toEqual([{
      name: "a_ellie",
      agentId: "a_ellie",
      text: "hello",
    }]);
  });

  it("does not infer agentId from an a_-prefixed name", async () => {
    const seen: unknown[] = [];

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
          genCommandId: () => "cmd_prompt_prefixed_name",
          daemonEnqueue: async (_kind, request, _caller, options) => {
            seen.push(request);
            return {
              commandId: options.commandId,
              status: "pending",
              createdAt: 1_000,
              revision: 1,
              seq: 0,
            };
          },
        },
      },
    );

    expect(res.status).toBe(201);
    expect(seen).toEqual([{
      name: "a_team",
      text: "hello by name",
    }]);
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
    const enqueued: Array<{ commandId?: string; request: unknown }> = [];
    const daemonEnqueue = vi.fn(async (_kind, request, _caller, options) => {
      enqueued.push({ commandId: options.commandId, request });
      return {
        commandId: options.commandId,
        status: "pending",
        createdAt: 1_000,
        revision: 1,
        seq: enqueued.length,
      };
    });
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
        commandIngress: { genCommandId: () => "cmd_voice_1", daemonEnqueue },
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

    expect(enqueued).toEqual([{
      commandId: "cmd_voice_1",
      request: {
        name: "vector",
        text: "Make it 24 on Nexus.",
      },
    }]);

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
        commandIngress: { genCommandId: () => "cmd_rejected_1", daemonEnqueue },
        evaluateBeforeSend: async (message: HookMessage) => ({
          action: "reject" as const,
          message,
          executedBy: [],
        }),
      },
    );
    expect(rejectRes.status).toBe(403);
    expect(enqueued).toHaveLength(1);
  });

  it("executes the userland voice-cleanup hook end-to-end on POST /api/conversation/prompt with Ed25519 receipt", async () => {
    const enqueued = new Map<string, unknown>();
    const daemonEnqueue = vi.fn(async (_kind, request, _caller, options) => {
      enqueued.set(options.commandId, request);
      return {
        commandId: options.commandId,
        status: "pending",
        createdAt: 1_000,
        revision: 1,
        seq: enqueued.size,
      };
    });
    const root = await mkdtemp(join(tmpdir(), "nexus-prompt-voice-e2e-"));
    const hookDb = await createGatewayStore({ url: `file:${join(root, "hooks.db")}` });
    await applyGatewayDurableTestSchema(hookDb);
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
          commandIngress: { genCommandId: () => "cmd_voice_e2e", daemonEnqueue },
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

      expect(enqueued.get("cmd_voice_e2e")).toEqual({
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
          commandIngress: { genCommandId: () => "cmd_typed_e2e", daemonEnqueue },
          evaluateBeforeSend,
        },
      );
      expect(typedRes.status).toBe(201);
      expect(enqueued.get("cmd_typed_e2e")).toEqual({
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
      await rm(root, { recursive: true, force: true });
    }
  });
});
