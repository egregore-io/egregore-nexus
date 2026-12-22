// @vitest-environment node
import { mkdir, mkdtemp, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";

import { removeTempPath } from "../../test/removeTempPath";
import { messageToAguiEvents } from "../agui/mapMessage";
import { sendSchema, spawnSchema } from "../api/schemas";
import { applyCanonicalProjection } from "../projection/apply";
import { canonicalAgentShow, canonicalMessageById, canonicalThreadHistory } from "../read/canonical";
import { createGatewayStore } from "../store/client";
import { applyDurableHooksTestSchema } from "./test-fixtures/durableHooksSchema";
import {
  AutoReplyMode,
  BeforeAutoReplyAction,
  Kind,
  Locality,
  Scope,
  type GatewayHookCapabilities,
  type HookEvaluationRequest,
  type HookEvaluationResponse,
} from "@shared/types";
import { registerGatewayHookBridge, type GatewayHookConnection as BridgeConn } from "./bridge";
import { HookEngine } from "./engine";
import { createGatewayHookService, type GatewayHookConnection as ServiceConn } from "./service";

describe("Gateway before_auto_reply hook & autoReply surface", () => {
  it("dispatches before_auto_reply through the bridge for allow, veto, rewrite, and empty rewrite", async () => {
    let capabilities: GatewayHookCapabilities | undefined;
    let handler:
      | ((request: HookEvaluationRequest) => Promise<HookEvaluationResponse>)
      | undefined;
    const connection: BridgeConn = {
      registerHooks(nextCaps, nextHandler) {
        capabilities = nextCaps;
        handler = nextHandler;
        return () => {};
      },
    };

    const decisions: Array<{ action?: string; text?: string }> = [
      { action: "allow" },
      { action: "veto" },
      { action: "rewrite", text: "rewritten auto reply" },
      { action: "rewrite", text: "   " },
    ];
    const observedPayloads: unknown[] = [];

    const engine = new HookEngine({
      snapshot: () => ({
        generation: "gen-t954",
        createdAt: 1,
        hooks: [
          {
            version: 1,
            id: "ar-policy",
            event: "before_auto_reply",
            order: 10,
            enabled: true,
            onFailure: "reject",
            manifestPath: "/tmp/ar-policy.toml",
            timeoutMs: 1000,
            handler: {
              kind: "local",
              entry: "/tmp/ar-policy.mjs",
              entrypoint: "ar-policy.mjs",
              run: ["node", "/tmp/ar-policy.mjs"],
              passEnv: [],
            },
          },
        ],
      }),
      runner: {
        run: async (_hook, invocation) => {
          observedPayloads.push(invocation);
          return decisions.shift() ?? { action: "allow" };
        },
      },
    });

    registerGatewayHookBridge({
      connection,
      engine,
      generation: () => "gen-t954",
    });

    expect(capabilities?.events).toContain("before_auto_reply");

    const baseRequest = {
      agentId: "a_worker",
      sessionId: "s_worker",
      origin: {
        name: "Owner@desk",
        kind: Kind.Human,
      },
      scope: Scope.Dm,
      target: { verb: "dm" as const, name: "Owner@desk" },
      draftText: "Original assistant text",
      triggeringMessageIds: ["m_1", "m_2"],
    };

    const allowRes = await handler?.({
      event: "before_auto_reply",
      request: { evaluationId: "ar_1", ...baseRequest },
    });
    expect(allowRes).toEqual({
      event: "before_auto_reply",
      result: {
        evaluationId: "ar_1",
        action: BeforeAutoReplyAction.Allow,
        executedBy: [],
      },
    });
    expect(observedPayloads[0]).toMatchObject(baseRequest);

    const vetoRes = await handler?.({
      event: "before_auto_reply",
      request: { evaluationId: "ar_2", ...baseRequest },
    });
    expect(vetoRes).toEqual({
      event: "before_auto_reply",
      result: {
        evaluationId: "ar_2",
        action: BeforeAutoReplyAction.Veto,
        executedBy: [],
      },
    });

    const rewriteRes = await handler?.({
      event: "before_auto_reply",
      request: { evaluationId: "ar_3", ...baseRequest },
    });
    expect(rewriteRes).toEqual({
      event: "before_auto_reply",
      result: {
        evaluationId: "ar_3",
        action: BeforeAutoReplyAction.Rewrite,
        text: "rewritten auto reply",
        executedBy: [],
      },
    });

    const emptyRewriteRes = await handler?.({
      event: "before_auto_reply",
      request: { evaluationId: "ar_4", ...baseRequest },
    });
    expect(emptyRewriteRes).toEqual({
      event: "before_auto_reply",
      result: {
        evaluationId: "ar_4",
        action: BeforeAutoReplyAction.Rewrite,
        text: "   ",
        executedBy: [],
      },
    });
  });

  it("loads and executes a local before_auto_reply hook manifest end-to-end", async () => {
    const root = await mkdtemp(join(tmpdir(), "nexus-ar-hook-svc-"));
    const hooks = join(root, "gateway", "hooks.d");
    const db = await createGatewayStore({ url: `file:${join(root, "gateway.db")}` });
    await applyDurableHooksTestSchema(db);
    let evaluate: ((request: HookEvaluationRequest) => Promise<HookEvaluationResponse>) | undefined;
    const connection: ServiceConn = {
      ready: Promise.resolve(),
      registerHooks(_caps, handler) {
        evaluate = handler;
        return () => {};
      },
      close() {},
    };

    try {
      await mkdir(hooks, { recursive: true });
      await writeFile(
        join(hooks, "rewrite-ar.mjs"),
        [
          "let raw = '';",
          "for await (const chunk of process.stdin) raw += chunk;",
          "const input = JSON.parse(raw);",
          "if (input.origin.name === 'blocked@node') {",
          "  process.stdout.write(JSON.stringify({ action: 'veto' }));",
          "} else {",
          "  process.stdout.write(JSON.stringify({ action: 'rewrite', text: `[prefix] ${input.draftText}` }));",
          "}",
        ].join("\n"),
      );
      await writeFile(
        join(hooks, "rewrite-ar.toml"),
        [
          "version = 1",
          "id = \"rewrite-ar\"",
          "event = \"before_auto_reply\"",
          "order = 10",
          "on_failure = \"reject\"",
          "[handler]",
          "kind = \"local\"",
          "entry = \"rewrite-ar.mjs\"",
          "run = [\"node\", \"{entry}\"]",
        ].join("\n"),
      );

      const service = await createGatewayHookService({
        db,
        nexusHome: root,
        connection,
      });

      const rewritten = await evaluate?.({
        event: "before_auto_reply",
        request: {
          evaluationId: "ar_live_1",
          sessionId: "s_1",
          origin: { name: "Owner@desk", kind: Kind.Human },
          scope: Scope.Dm,
          target: { verb: "dm", name: "Owner@desk" },
          draftText: "done",
          triggeringMessageIds: ["m_9"],
        },
      });
      expect(rewritten?.event).toBe("before_auto_reply");
      if (rewritten?.event !== "before_auto_reply") throw new Error("unexpected event");
      expect(rewritten.result.action).toBe(BeforeAutoReplyAction.Rewrite);
      expect(rewritten.result.text).toBe("[prefix] done");
      expect(rewritten.result.executedBy).toHaveLength(1);

      const vetoed = await evaluate?.({
        event: "before_auto_reply",
        request: {
          evaluationId: "ar_live_2",
          sessionId: "s_1",
          origin: { name: "blocked@node", kind: Kind.Agent },
          scope: Scope.Dm,
          target: { verb: "dm", name: "blocked@node" },
          draftText: "done",
          triggeringMessageIds: ["m_10"],
        },
      });
      if (vetoed?.event !== "before_auto_reply") throw new Error("unexpected event");
      expect(vetoed.result.action).toBe(BeforeAutoReplyAction.Veto);

      await service.close();
    } finally {
      db.close();
      await removeTempPath(root, { recursive: true });
    }
  });

  it("validates autoReply schemas, agent defaults, and projects autoReply across canonical reads and AG-UI", async () => {
    expect(
      sendSchema.parse({ to: { verb: "dm", name: "owner" }, body: "hi", autoReply: true }),
    ).toMatchObject({ autoReply: true });
    expect(
      spawnSchema.parse({ kind: "codex", headless: true, autoReply: "all" }),
    ).toMatchObject({ autoReply: AutoReplyMode.All });
    expect(() => spawnSchema.parse({ kind: "codex", autoReply: "bogus" })).toThrow();

    const root = await mkdtemp(join(tmpdir(), "nexus-ar-proj-"));
    const db = await createGatewayStore({ url: `file:${join(root, "gateway.db")}` });
    await applyDurableHooksTestSchema(db);
    try {
      await db.batch([
        "INSERT INTO identities_directory_v1 (agent_id, name, tier, status, active_session_id, updated_at) VALUES ('a_acp','acp-bot','agent','online','s_acp',1)",
        "INSERT INTO identities_metadata_v1 (agent_id, metadata_json, revision, updated_at) VALUES ('a_acp','{}',1,1)",
        "INSERT INTO core_shared_runtime_status_v1 (runtime_id, session_id, agent_id, harness, mode, backend, status, started_at, updated_at, account_ref, model_report_revision, supervision_revision) VALUES ('rt_acp','s_acp','a_acp','codex','headless','acp','idle',1,1,NULL,0,0)",
        "INSERT INTO core_shared_sessions_v1 (session_id, agent_id, project, name, harness, cwd, presence, active, started_at, stopped_at) VALUES ('s_acp','a_acp',NULL,'acp-bot','codex','/tmp','idle',1,1,NULL)",
        "INSERT INTO identities_directory_v1 (agent_id, name, tier, status, active_session_id, updated_at) VALUES ('a_pty','pty-bot','agent','online','s_pty',1)",
        "INSERT INTO identities_metadata_v1 (agent_id, metadata_json, revision, updated_at) VALUES ('a_pty','{}',1,1)",
        "INSERT INTO core_shared_runtime_status_v1 (runtime_id, session_id, agent_id, harness, mode, backend, status, started_at, updated_at, account_ref, model_report_revision, supervision_revision) VALUES ('rt_pty','s_pty','a_pty','codex','headed','pty','idle',1,1,NULL,0,0)",
        "INSERT INTO core_shared_sessions_v1 (session_id, agent_id, project, name, harness, cwd, presence, active, started_at, stopped_at) VALUES ('s_pty','a_pty',NULL,'pty-bot','codex','/tmp','idle',1,1,NULL)",
        "INSERT INTO core_shared_threads_v1 (thread_id, name, project, archived_at, created_at, updated_at) VALUES ('t_dev','dev',NULL,NULL,1,1)",
        "INSERT INTO core_shared_thread_messages_v1 (message_id, kind, from_name, from_agent_id, to_name, to_agent_id, thread_id, topic, summary, body, provenance_json, created_at, metadata_json, mention_json, project) VALUES ('m_ar_proj','thread','acp-bot','a_acp','dev',NULL,'t_dev',NULL,NULL,'auto-reply response','{\"from\":\"acp-bot\",\"kind\":\"agent\",\"locality\":\"local\",\"thread\":\"dev\"}',100,'{\"auto_reply\":true}','[]',NULL)",
      ], "write");

      const acpShow = await canonicalAgentShow(db, "a_acp");
      expect(acpShow?.agent.autoReply).toBe(AutoReplyMode.Humans);

      const ptyShow = await canonicalAgentShow(db, "a_pty");
      expect(ptyShow?.agent.autoReply).toBe(AutoReplyMode.Off);

      await applyCanonicalProjection(db, {
        version: 1,
        daemonEpoch: "ep_1",
        seq: 1,
        eventId: "ev_ar_1",
        occurredAt: 100,
        kind: "message.accepted",
        payload: {
          messageId: "m_ar_proj",
          scope: "thread",
          kind: "thread",
          fromName: "acp-bot",
          fromAgentId: "a_acp",
          toName: "dev",
          threadId: "t_dev",
          body: "auto-reply response",
          autoReply: true,
          provenance: {
            from: "acp-bot",
            kind: "agent",
            locality: "local",
            thread: "dev",
          },
          createdAt: 100,
        },
      });

      const byId = await canonicalMessageById(db, "m_ar_proj", "operator");
      expect(byId?.autoReply).toBe(true);

      const threadHist = await canonicalThreadHistory(db, "dev", { limit: 10 });
      expect(threadHist.rows).toHaveLength(1);
      expect(threadHist.rows[0]?.autoReply).toBe(true);

      const aguiEvents = messageToAguiEvents({
        id: "m_ar_proj",
        project: "default",
        from: "acp-bot",
        scope: Scope.Thread,
        thread: "t_dev",
        body: "auto-reply response",
        provenance: {
          from: "acp-bot",
          kind: Kind.Agent,
          locality: Locality.Local,
          thread: "dev",
        },
        createdAt: 100,
        autoReply: true,
      });
      expect(aguiEvents[0]).toMatchObject({
        type: "TEXT_MESSAGE_START",
        autoReply: true,
      });
    } finally {
      db.close();
      await removeTempPath(root, { recursive: true });
    }
  });
});
