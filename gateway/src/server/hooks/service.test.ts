// @vitest-environment node
import { randomUUID } from "node:crypto";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer as createSocketServer, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { describe, expect, it } from "vitest";

import { removeTempPath } from "../../test/removeTempPath";
import {
  resetSharedDaemonPushConnectorForTests,
  sharedDaemonPushConnector,
} from "../agui/daemonPushRelay.mjs";
import { recorderOwnsAgentHook } from "../recording/config";
import { createGatewayStore } from "../store/client";
import { applyDurableHooksTestSchema } from "./test-fixtures/durableHooksSchema";
import type {
  GatewayHookCapabilities,
  HookEvaluationRequest,
  HookEvaluationResponse,
} from "@shared/types";
import { createBeforeSendAdapter } from "./eventAdapter";
import { createGatewayHookService, type GatewayHookConnection } from "./service";

describe("Gateway hook service", () => {
  it("starts one signed pipeline, retains the last good generation, and closes cleanly", async () => {
    const root = await mkdtemp(join(tmpdir(), "nexus-hook-service-"));
    const hooks = join(root, "gateway", "hooks.d");
    const db = await createGatewayStore({ url: `file:${join(root, "gateway.db")}` });
    await applyDurableHooksTestSchema(db);
    let capabilities: GatewayHookCapabilities | undefined;
    let evaluate: ((request: HookEvaluationRequest) => Promise<HookEvaluationResponse>) | undefined;
    let bridgeClosed = false;
    let connectionClosed = false;
    let registrations = 0;
    const connection: GatewayHookConnection = {
      ready: Promise.resolve(),
      registerHooks(next, handler) {
        registrations += 1;
        capabilities = next;
        evaluate = handler;
        return () => { bridgeClosed = true; };
      },
      close() { connectionClosed = true; },
    };

    try {
      await mkdir(hooks, { recursive: true });
      await writeFile(join(hooks, "redact.mjs"), [
        "let body = '';",
        "for await (const chunk of process.stdin) body += chunk;",
        "const input = JSON.parse(body);",
        "process.stdout.write(JSON.stringify({ metadata: { tested: input.handler.hookId } }));",
      ].join("\n"));
      await writeFile(join(hooks, "redact.toml"), [
        "version = 1",
        "id = \"redact\"",
        "event = \"before_send\"",
        "order = 10",
        "[handler]",
        "kind = \"local\"",
        "entry = \"redact.mjs\"",
        "run = [\"node\", \"{entry}\"]",
      ].join("\n"));

      const service = await createGatewayHookService({
        db,
        nexusHome: root,
        connection,
        now: (() => { let value = 100; return () => ++value; })(),
      });
      expect(capabilities).toMatchObject({ events: ["before_send", "before_auto_reply"] });

      const response = await evaluate?.({
        event: "before_send",
        request: {
          evaluationId: "he_message",
          message: {
            sender: { name: "fixture-sender" },
            target: { verb: "post", thread: "release" },
            body: "hello",
            mention: [],
            metadata: {},
          },
        },
      });
      expect(response?.event).toBe("before_send");
      if (response?.event !== "before_send") throw new Error("missing before_send response");
      expect(response.result.message.metadata).toEqual({ tested: "redact" });
      const executedBy = response.result.executedBy ?? [];
      expect(executedBy).toHaveLength(1);
      expect(executedBy[0]).toMatchObject({
        hookId: "redact",
        invocationId: expect.stringMatching(/^hi_/),
        outcome: "completed",
        attestation: { algorithm: "ed25519" },
      });

      const publicView = await service.list(false);
      expect(JSON.stringify(publicView)).not.toContain(root);
      expect(JSON.stringify(publicView)).not.toContain('"run"');
      expect(JSON.stringify(publicView)).not.toContain('"entrypoint"');
      const adminView = await service.list(true);
      const adminHooks = adminView.hooks as Array<{
        manifestPath: string;
        handler: { run: string[] };
      }>;
      expect(adminHooks[0]?.manifestPath).toBe(join(hooks, "redact.toml"));
      expect(adminHooks[0]?.handler.run).toEqual(["node", join(hooks, "redact.mjs")]);

      const audit = await service.audit(20) as { executions: Array<Record<string, unknown>> };
      expect(audit.executions).toHaveLength(1);
      expect(audit.executions[0]).toMatchObject({ hookId: "redact", verified: true });
      const publicAudit = await service.audit(20, false) as {
        executions: Array<Record<string, unknown>>;
      };
      expect(publicAudit.executions[0]).toMatchObject({
        executedBy: { hookId: "redact" },
        verified: true,
      });
      expect(JSON.stringify(publicAudit)).not.toContain(root);
      expect((await service.publicKey()).publicKey).toContain("BEGIN PUBLIC KEY");

      const generation = service.generation();
      await writeFile(join(hooks, "redact.toml"), "version = 1\nid = false\n");
      const reload = await service.reload();
      expect(reload.activated).toBe(false);
      expect(service.generation()).toBe(generation);
      expect(service.errors()).not.toEqual([]);
      expect(registrations).toBe(1);
      expect(JSON.stringify(await service.list(false))).not.toContain(root);

      await writeFile(join(hooks, "redact.toml"), [
        "version = 1",
        "id = \"redact\"",
        "event = \"before_send\"",
        "order = 11",
        "[handler]",
        "kind = \"local\"",
        "entry = \"redact.mjs\"",
        "run = [\"node\", \"{entry}\"]",
      ].join("\n"));
      expect((await service.reload()).activated).toBe(true);
      expect(service.generation()).not.toBe(generation);
      expect(registrations).toBe(2);

      await service.close();
      expect(bridgeClosed).toBe(true);
      expect(connectionClosed).toBe(false);
    } finally {
      db.close();
      await removeTempPath(root, { recursive: true });
    }
  });

  it("audits an artifact-read failure and continues with signed provenance", async () => {
    const root = await mkdtemp(join(tmpdir(), "nexus-hook-digest-failure-"));
    const hooks = join(root, "gateway", "hooks.d");
    const entry = join(hooks, "gone.mjs");
    const db = await createGatewayStore({ url: `file:${join(root, "gateway.db")}` });
    await applyDurableHooksTestSchema(db);
    let evaluate: ((request: HookEvaluationRequest) => Promise<HookEvaluationResponse>) | undefined;
    const connection: GatewayHookConnection = {
      ready: Promise.resolve(),
      registerHooks(_capabilities, handler) {
        evaluate = handler;
        return () => undefined;
      },
      close() {},
    };
    try {
      await mkdir(hooks, { recursive: true });
      await writeFile(entry, "process.stdout.write('{}');\n");
      await writeFile(join(hooks, "gone.toml"), [
        "version = 1",
        "id = \"gone\"",
        "event = \"before_send\"",
        "on_failure = \"continue\"",
        "[handler]",
        "kind = \"local\"",
        "entry = \"gone.mjs\"",
        "run = [\"node\", \"{entry}\"]",
      ].join("\n"));
      const service = await createGatewayHookService({ db, nexusHome: root, connection });
      await rm(entry);

      const response = await evaluate?.({
        event: "before_send",
        request: {
          evaluationId: "he_digest_failure",
          message: {
            sender: { name: "fixture-sender" },
            target: { verb: "post", thread: "release" },
            body: "hello",
            mention: [],
            metadata: {},
          },
        },
      });

      if (response?.event !== "before_send") throw new Error("missing result");
      expect(response.result.executedBy).toMatchObject([
        { hookId: "gone", artifactDigest: "unavailable", outcome: "continued_failure" },
      ]);
      expect((await service.auditStore.executions())[0]).toMatchObject({
        artifactDigest: "unavailable",
        outcome: "continued_failure",
      });
      await service.close();
    } finally {
      db.close();
      await removeTempPath(root, { recursive: true });
    }
  });

  it("resumes after completed handlers and replays the completed pipeline", async () => {
    const root = await mkdtemp(join(tmpdir(), "nexus-hook-resume-"));
    const hooks = join(root, "gateway", "hooks.d");
    const db = await createGatewayStore({ url: `file:${join(root, "gateway.db")}` });
    await applyDurableHooksTestSchema(db);
    let evaluate: ((request: HookEvaluationRequest) => Promise<HookEvaluationResponse>) | undefined;
    const calls = new Map<string, number>();
    const connection: GatewayHookConnection = {
      ready: Promise.resolve(),
      registerHooks(_capabilities, handler) {
        evaluate = handler;
        return () => undefined;
      },
      close() {},
    };
    try {
      await mkdir(hooks, { recursive: true });
      for (const [id, order, failure] of [
        ["first", 10, "continue"],
        ["second", 20, "reject"],
      ] as const) {
        await writeFile(join(hooks, `${id}.mjs`), "export default {};\n");
        await writeFile(join(hooks, `${id}.toml`), [
          "version = 1",
          `id = "${id}"`,
          "event = \"before_send\"",
          `order = ${order}`,
          `on_failure = "${failure}"`,
          "[handler]",
          "kind = \"local\"",
          `entry = "${id}.mjs"`,
          "run = [\"node\", \"{entry}\"]",
        ].join("\n"));
      }
      const service = await createGatewayHookService({
        db,
        nexusHome: root,
        connection,
        runner: {
          async run(hook) {
            const count = (calls.get(hook.id) ?? 0) + 1;
            calls.set(hook.id, count);
            if (hook.id === "second" && count === 1) throw new Error("retry me");
            return { metadata: { [hook.id]: count } };
          },
        },
      });
      const request: HookEvaluationRequest = {
        event: "before_send",
        request: {
          evaluationId: "he_resume",
          message: {
            sender: { name: "fixture-sender" },
            target: { verb: "post", thread: "release" },
            body: "hello",
            mention: [],
            metadata: {},
          },
        },
      };

      await expect(evaluate?.(request)).rejects.toThrow("retry me");
      const completed = await evaluate?.(request);
      const replayed = await evaluate?.(request);
      expect(completed).toEqual(replayed);
      expect(calls).toEqual(new Map([["first", 1], ["second", 2]]));
      if (completed?.event !== "before_send") throw new Error("missing result");
      expect(completed.result.message.metadata).toEqual({ first: 1, second: 2 });
      expect(completed.result.executedBy).toHaveLength(2);
      await service.close();
    } finally {
      db.close();
      await removeTempPath(root, { recursive: true });
    }
  });

  it("evaluates direct before_send calls for prompt ingress with fast-path when no hooks are loaded", async () => {
    const root = await mkdtemp(join(tmpdir(), "nexus-hook-prompt-"));
    const hooks = join(root, "gateway", "hooks.d");
    const db = await createGatewayStore({ url: `file:${join(root, "gateway.db")}` });
    await applyDurableHooksTestSchema(db);
    try {
      const emptyService = await createGatewayHookService({ db, nexusHome: root });
      const passthrough = await emptyService.evaluateBeforeSend({
        sender: { name: "operator" },
        target: { verb: "dm", name: "vector" },
        body: "unchanged",
        mention: [],
        metadata: {},
      });
      expect(passthrough.action).toBe("continue");
      expect(passthrough.message.body).toBe("unchanged");
      expect(passthrough.executedBy).toEqual([]);
      await emptyService.close();

      await mkdir(hooks, { recursive: true });
      await writeFile(join(hooks, "clean.mjs"), [
        "let raw = '';",
        "for await (const chunk of process.stdin) raw += chunk;",
        "const input = JSON.parse(raw);",
        "if (input.message?.metadata?.origin !== 'voice') {",
        "  process.stdout.write(JSON.stringify({ action: 'continue' }));",
        "} else {",
        "  process.stdout.write(JSON.stringify({ action: 'continue', message: { body: 'Cleaned.' }, metadata: { cleaned: true } }));",
        "}",
      ].join("\n"));
      await writeFile(join(hooks, "clean.toml"), [
        "version = 1",
        "id = \"clean\"",
        "event = \"before_send\"",
        "order = 10",
        "[handler]",
        "kind = \"local\"",
        "entry = \"clean.mjs\"",
        "run = [\"node\", \"{entry}\"]",
      ].join("\n"));

      const service = await createGatewayHookService({ db, nexusHome: root });
      const altered = await service.evaluateBeforeSend({
        sender: { name: "operator" },
        target: { verb: "dm", name: "vector" },
        body: "um raw",
        mention: [],
        metadata: { origin: "voice" },
      });
      expect(altered.action).toBe("continue");
      expect(altered.message.body).toBe("Cleaned.");
      expect(altered.message.metadata).toMatchObject({ origin: "voice", cleaned: true });
      expect(altered.executedBy).toHaveLength(1);
      expect(altered.executedBy[0]?.hookId).toBe("clean");
      expect(altered.executedBy[0]?.attestation).toMatchObject({ algorithm: "ed25519" });
      await service.close();
    } finally {
      db.close();
      await removeTempPath(root, { recursive: true });
    }
  });

  it("skips spawning voice-cleanup before_send hook and writes zero audit rows for non-voice sends", async () => {
    const root = await mkdtemp(join(tmpdir(), "nexus-hook-skip-nonvoice-"));
    const hooks = join(root, "gateway", "hooks.d");
    const db = await createGatewayStore({ url: `file:${join(root, "gateway.db")}` });
    await applyDurableHooksTestSchema(db);
    try {
      await mkdir(hooks, { recursive: true });
      await writeFile(join(hooks, "entry.mjs"), "process.stdout.write('{}');\n");
      // Legacy manifest shape without explicit [match] (matches already-installed voice-cleanup.toml).
      await writeFile(join(hooks, "voice-cleanup.toml"), [
        "version = 1",
        "id = \"voice-cleanup\"",
        "event = \"before_send\"",
        "order = 10",
        "[handler]",
        "kind = \"local\"",
        "entry = \"entry.mjs\"",
        "entrypoint = \"voiceCleanupBeforeSend\"",
        "run = [\"node\", \"{entry}\"]",
      ].join("\n"));

      let runnerCalls = 0;
      const countingRunner = {
        async run() {
          runnerCalls += 1;
          return {
            action: "continue",
            message: { body: "Cleaned voice." },
            metadata: { voiceCleanup: { status: "cleaned" } },
          };
        },
      };
      const service = await createGatewayHookService({
        db,
        nexusHome: root,
        runner: countingRunner,
      });

      // 1. Non-voice prompt skips spawning and audit writes completely.
      const typed = await service.evaluateBeforeSend({
        sender: { name: "operator" },
        target: { verb: "dm", name: "PA" },
        body: "plain typed prompt",
        mention: [],
        metadata: {},
      });
      expect(typed.action).toBe("continue");
      expect(typed.message.body).toBe("plain typed prompt");
      expect(typed.executedBy).toEqual([]);
      expect(runnerCalls).toBe(0);
      const evalCountAfterTyped = Number(
        (await db.execute("SELECT COUNT(*) AS n FROM gateway_hook_pipeline_evaluations")).rows[0]?.n ?? 0,
      );
      expect(evalCountAfterTyped).toBe(0);

      // 2. Non-voice daemon-bridged before_send also skips spawning and audit writes.
      const bridgedNonVoice = await service.engine.run(
        createBeforeSendAdapter(),
        {
          sender: { name: "kernel" },
          target: { verb: "dm", name: "triage" },
          body: "typed dm",
          mention: [],
          metadata: {},
        },
        { evaluationId: "he_dm_typed", messageId: "he_dm_typed" },
      );
      expect(bridgedNonVoice.action).toBe("continue");
      expect(bridgedNonVoice.message.body).toBe("typed dm");
      expect(bridgedNonVoice.executedBy).toEqual([]);
      expect(runnerCalls).toBe(0);

      // 3. Voice-origin prompt still runs voice-cleanup when not excluded.
      const voice = await service.evaluateBeforeSend({
        sender: { name: "operator" },
        target: { verb: "dm", name: "PA" },
        body: "um raw voice",
        mention: [],
        metadata: { origin: "voice" },
      });
      expect(voice.action).toBe("continue");
      expect(voice.message.body).toBe("Cleaned voice.");
      expect(voice.executedBy).toHaveLength(1);
      expect(runnerCalls).toBe(1);

      // 4. Synchronous prompt ingress excludes voice-cleanup completely (0 spawns, 0 audit rows)
      // while preserving all other before_send hooks.
      const excluded = await service.evaluateBeforeSend(
        {
          sender: { name: "operator" },
          target: { verb: "dm", name: "PA" },
          body: "um raw voice skipped on prompt",
          mention: [],
          metadata: { origin: "voice" },
        },
        "he_prompt_excluded",
        { excludeHookIds: ["voice-cleanup"] },
      );
      expect(excluded.action).toBe("continue");
      expect(excluded.message.body).toBe("um raw voice skipped on prompt");
      expect(excluded.executedBy).toEqual([]);
      expect(runnerCalls).toBe(1);

      await service.close();
    } finally {
      db.close();
      await removeTempPath(root, { recursive: true });
    }
  });

  it("resolves tool_calls agent metadata through declared shared views preserving runtime_id != session_id", async () => {
    const root = await mkdtemp(join(tmpdir(), "nexus-hook-shared-views-"));
    const hooks = join(root, "gateway", "hooks.d");
    const db = await createGatewayStore({ url: `file:${join(root, "gateway.db")}` });
    await applyDurableHooksTestSchema(db);
    try {
      await db.execute(
        "INSERT INTO identities_directory_v1 (agent_id, name, tier, status, active_session_id, updated_at) VALUES ('a_split', 'vector-split', 'agent', 'online', 's_distinct_99', 100)",
      );
      await db.execute(
        "INSERT INTO core_shared_sessions_v1 (session_id, agent_id, project, name, harness, cwd, presence, active, started_at, stopped_at) VALUES ('s_distinct_99', 'a_split', NULL, 'vector-split', 'codex', '/work/split-repo', 'idle', 1, 200, NULL)",
      );
      await db.execute(
        "INSERT INTO core_shared_runtime_status_v1 (runtime_id, session_id, agent_id, harness, mode, backend, status, started_at, updated_at, account_ref, model_report_revision, supervision_revision) VALUES ('rt_distinct_1', 's_distinct_99', 'a_split', 'codex', 'headless', 'acp', 'idle', 200, 200, NULL, 0, 0)",
      );

      await mkdir(hooks, { recursive: true });
      const seenPath = join(root, "seen-meta.json");
      await writeFile(join(hooks, "observe.mjs"), [
        "import { writeFileSync } from 'node:fs';",
        "let raw = '';",
        "for await (const chunk of process.stdin) raw += chunk;",
        `writeFileSync(${JSON.stringify(seenPath)}, raw);`,
        "process.stdout.write(JSON.stringify({ ok: true }));",
      ].join("\n"));
      await writeFile(join(hooks, "observe.toml"), [
        "version = 1",
        "id = \"observe\"",
        "event = \"tool_calls\"",
        "order = 10",
        "[handler]",
        "kind = \"local\"",
        "entry = \"observe.mjs\"",
        "run = [\"node\", \"{entry}\"]",
      ].join("\n"));

      const service = await createGatewayHookService({
        db,
        nexusHome: root,
      });
      try {
        await service.toolCallsDispatcher!.observeAgentHookEvent({
          binding: { agentId: "a_split", sessionId: "s_distinct_99", runtimeId: "rt_distinct_1" },
          document: {
            kind: "tool_call",
            data: {
              toolCallId: "tc_1",
              tool: "shell",
              status: "completed",
              input: { command: "ls" },
              output: "ok",
            },
          },
        });
        await service.toolCallsDispatcher!.settled();
        const { readFileSync, existsSync } = await import("node:fs");
        expect(existsSync(seenPath)).toBe(true);
        const delivered = JSON.parse(readFileSync(seenPath, "utf8")) as Record<string, unknown>;
        expect(delivered).toMatchObject({
          agentId: "a_split",
          agentName: "vector-split",
          sessionId: "s_distinct_99",
          runtimeId: "rt_distinct_1",
          harness: "codex",
          cwd: "/work/split-repo",
        });
      } finally {
        await service.close();
      }
    } finally {
      db.close();
      await removeTempPath(root, { recursive: true });
    }
  });

  it("allows fail-open before_send evaluations when audit record writes fail", async () => {
    const root = await mkdtemp(join(tmpdir(), "nexus-hook-audit-write-fail-"));
    const hooks = join(root, "gateway", "hooks.d");
    const db = await createGatewayStore({ url: `file:${join(root, "gateway.db")}` });
    await applyDurableHooksTestSchema(db);
    let evaluate: ((request: HookEvaluationRequest) => Promise<HookEvaluationResponse>) | undefined;
    const connection: GatewayHookConnection = {
      ready: Promise.resolve(),
      registerHooks(_capabilities, handler) {
        evaluate = handler;
        return () => undefined;
      },
      close() {},
    };
    try {
      await mkdir(hooks, { recursive: true });
      await writeFile(join(hooks, "tag.mjs"), [
        "let body = '';",
        "for await (const chunk of process.stdin) body += chunk;",
        "process.stdout.write(JSON.stringify({ action: 'continue', metadata: { tagged: true } }));",
      ].join("\n"));
      await writeFile(join(hooks, "tag.toml"), [
        "version = 1",
        "id = \"tag\"",
        "event = \"before_send\"",
        "on_failure = \"continue\"",
        "[handler]",
        "kind = \"local\"",
        "entry = \"tag.mjs\"",
        "run = [\"node\", \"{entry}\"]",
      ].join("\n"));

      const service = await createGatewayHookService({ db, nexusHome: root, connection });
      try {
        await db.execute("PRAGMA query_only = ON");

        const bridged = await evaluate?.({
          event: "before_send",
          request: {
            evaluationId: "he_readonly_bridge",
            message: {
              sender: { name: "person" },
              target: { verb: "dm", name: "agent" },
              body: "hello despite readonly audit db",
              mention: [],
              metadata: {},
            },
          },
        });
        expect(bridged?.event).toBe("before_send");
        if (bridged?.event !== "before_send") throw new Error("missing before_send result");
        expect(bridged.result.action).toBe("continue");
        expect(bridged.result.message.metadata).toEqual({ tagged: true });

        const direct = await service.evaluateBeforeSend({
          sender: { name: "person" },
          target: { verb: "dm", name: "agent" },
          body: "prompt despite readonly audit db",
          mention: [],
          metadata: {},
        });
        expect(direct.action).toBe("continue");
        expect(direct.message.metadata).toEqual({ tagged: true });
      } finally {
        await db.execute("PRAGMA query_only = OFF").catch(() => undefined);
        await service.close();
      }
    } finally {
      db.close();
      await removeTempPath(root, { recursive: true });
    }
  });

  it("advertises failClosedEvents and eventTimeoutsMs and preserves reject policy without blocking valid sends on audit failure", async () => {
    const root = await mkdtemp(join(tmpdir(), "nexus-hook-fail-closed-cap-"));
    const hooks = join(root, "gateway", "hooks.d");
    const db = await createGatewayStore({ url: `file:${join(root, "gateway.db")}` });
    await applyDurableHooksTestSchema(db);
    let capabilities: GatewayHookCapabilities | undefined;
    let evaluate: ((request: HookEvaluationRequest) => Promise<HookEvaluationResponse>) | undefined;
    const connection: GatewayHookConnection = {
      ready: Promise.resolve(),
      registerHooks(next, handler) {
        capabilities = next;
        evaluate = handler;
        return () => undefined;
      },
      close() {},
    };
    try {
      await mkdir(hooks, { recursive: true });
      await writeFile(join(hooks, "guard.mjs"), [
        "let body = '';",
        "for await (const chunk of process.stdin) body += chunk;",
        "const input = JSON.parse(body);",
        "const action = input.message?.body?.includes('forbidden') ? 'reject' : 'continue';",
        "process.stdout.write(JSON.stringify({ action }));",
      ].join("\n"));
      await writeFile(join(hooks, "guard.toml"), [
        "version = 1",
        "id = \"guard\"",
        "event = \"before_send\"",
        "timeout_ms = 5000",
        "on_failure = \"reject\"",
        "[handler]",
        "kind = \"local\"",
        "entry = \"guard.mjs\"",
        "run = [\"node\", \"{entry}\"]",
      ].join("\n"));

      const service = await createGatewayHookService({ db, nexusHome: root, connection });
      try {
        expect(capabilities).toMatchObject({
          events: ["before_send", "before_auto_reply"],
          activeEvents: ["before_send"],
          failClosedEvents: ["before_send"],
          eventTimeoutsMs: { before_send: 6000 },
        });

        await db.execute("PRAGMA query_only = ON");

        const allowed = await evaluate?.({
          event: "before_send",
          request: {
            evaluationId: "he_guard_allow",
            message: {
              sender: { name: "person" },
              target: { verb: "dm", name: "agent" },
              body: "safe message",
              mention: [],
              metadata: {},
            },
          },
        });
        if (allowed?.event !== "before_send") throw new Error("missing allow result");
        expect(allowed.result.action).toBe("continue");

        const rejected = await evaluate?.({
          event: "before_send",
          request: {
            evaluationId: "he_guard_reject",
            message: {
              sender: { name: "person" },
              target: { verb: "dm", name: "agent" },
              body: "forbidden message",
              mention: [],
              metadata: {},
            },
          },
        });
        if (rejected?.event !== "before_send") throw new Error("missing reject result");
        expect(rejected.result.action).toBe("reject");
      } finally {
        await db.execute("PRAGMA query_only = OFF").catch(() => undefined);
        await service.close();
      }
    } finally {
      db.close();
      await removeTempPath(root, { recursive: true });
    }
  });

  it("enables direct tool_calls observation on read-only startup and after daemon takeover releases probe ownership", async () => {
    const root = await mkdtemp(join(tmpdir(), "gateway-hooks-readonly-tool-"));
    const db = await createGatewayStore({ url: `file:${join(root, "gateway.db")}` });
    await applyDurableHooksTestSchema(db);
    try {
      const hooksDir = join(root, "gateway", "hooks.d");
      await mkdir(hooksDir, { recursive: true });
      const logFile = join(root, "tool-calls.log");
      await writeFile(
        join(hooksDir, "observe.mjs"),
        [
          "import { appendFileSync } from 'node:fs';",
          "let raw = '';",
          "for await (const chunk of process.stdin) raw += chunk;",
          "const parsed = JSON.parse(raw);",
          `appendFileSync(${JSON.stringify(logFile)}, JSON.stringify(parsed.toolCall ?? parsed) + '\\n');`,
          "process.stdout.write(JSON.stringify({ ok: true }));",
        ].join("\n"),
      );
      await writeFile(
        join(hooksDir, "observe.toml"),
        [
          "version = 1",
          'id = "observe-tools"',
          'event = "tool_calls"',
          "timeout_ms = 5000",
          'on_failure = "continue"',
          "[handler]",
          'kind = "local"',
          'entry = "observe.mjs"',
          'run = ["node", "{entry}"]',
        ].join("\n"),
      );

      let registeredHandler: ((event: unknown) => Promise<void> | void) | undefined;
      let registerCalls = 0;
      let detachCalls = 0;
      const connection: GatewayHookConnection = {
        ready: Promise.resolve(),
        close() {},
        registerHooks() {
          return () => {};
        },
        registerAgentHook(onEvent) {
          registerCalls += 1;
          registeredHandler = onEvent;
          return () => {
            detachCalls += 1;
            registeredHandler = undefined;
          };
        },
      };

      // Case 1: Dynamic takeover — while Gateway recording probes ownership, hook service stays
      // off the shared registerAgentHook slot; after releaseRecorderAgentHookOwnership() it
      // attaches directly and delivers exactly once.
      const takeoverSvc = await createGatewayHookService({
        db,
        nexusHome: root,
        connection,
        recorderOwnsAgentHook: true,
      });
      try {
        expect(registerCalls).toBe(0);
        expect(registeredHandler).toBeUndefined();

        takeoverSvc.releaseRecorderAgentHookOwnership();
        expect(registerCalls).toBe(1);
        expect(registeredHandler).toBeDefined();

        // Idempotent second call must not register twice.
        takeoverSvc.releaseRecorderAgentHookOwnership();
        expect(registerCalls).toBe(1);

        await registeredHandler!({
          protocol: "nexus.agent-hook/v1",
          invocationId: "inv_tool_1",
          binding: { agentId: "a_1", runtimeId: "rt_1", sessionId: "s_1" },
          document: {
            kind: "tool_call",
            data: { id: "tc_1", tool: "Bash", status: "completed", input: { command: "ls" } },
          },
        });
      } finally {
        await takeoverSvc.close();
      }
      expect(detachCalls).toBe(1);
      const deliveredLines = (await readFile(logFile, "utf8")).trim().split("\n").filter(Boolean);
      expect(deliveredLines).toHaveLength(1);

      // Case 2: Read-only startup (`recorderOwnsAgentHook: false`) attaches immediately on start.
      const readonlySvc = await createGatewayHookService({
        db,
        nexusHome: root,
        connection,
        recorderOwnsAgentHook: false,
      });
      try {
        expect(registerCalls).toBe(2);
        expect(registeredHandler).toBeDefined();
      } finally {
        await readonlySvc.close();
      }
      expect(detachCalls).toBe(2);
    } finally {
      db.close();
      await removeTempPath(root, { recursive: true });
    }
  });

  it("retries live connector resolution after missing manifest at boot and cancels retries on close", async () => {
    const encodeFrame = (value: unknown) => {
      const data = Buffer.from(JSON.stringify(value));
      const header = Buffer.alloc(4);
      header.writeUInt32BE(data.length);
      return Buffer.concat([header, data]);
    };
    const waitFor = async (predicate: () => boolean | Promise<boolean>, timeoutMs = 4000) => {
      const deadline = Date.now() + timeoutMs;
      while (Date.now() < deadline) {
        if (await predicate()) return;
        await new Promise((r) => setTimeout(r, 15));
      }
      throw new Error("timed out waiting for condition");
    };
    const readDeliveredLines = async (path: string) => {
      try {
        return (await readFile(path, "utf8")).trim().split("\n").filter(Boolean);
      } catch {
        return [];
      }
    };

    const startMockDaemon = async (nexusHome: string) => {
      const sockPath =
        process.platform === "win32"
          ? `\\\\.\\pipe\\nexus-hook-svc-test-${randomUUID()}`
          : join(nexusHome, "core.sock");
      const sockets = new Set<Socket>();
      const hellos: Array<Record<string, any>> = [];
      let hookPeer: Socket | undefined;
      const server = createSocketServer((socket) => {
        sockets.add(socket);
        socket.on("close", () => sockets.delete(socket));
        let buffer: Buffer = Buffer.alloc(0);
        socket.on("data", (chunk) => {
          buffer = Buffer.concat([buffer, chunk]);
          while (buffer.length >= 4 && buffer.length >= 4 + buffer.readUInt32BE(0)) {
            const len = buffer.readUInt32BE(0);
            const frame = JSON.parse(buffer.subarray(4, 4 + len).toString());
            buffer = buffer.subarray(4 + len);
            if (frame.t === "hello") {
              hellos.push(frame);
              socket.write(encodeFrame({ t: "ready", version: 1, daemonBootId: "late-daemon" }));
              if (frame.hooks?.events?.includes("agent.output")) {
                hookPeer = socket;
                socket.write(encodeFrame({ t: "agent.hook.ready", protocol: "nexus.agent-hook/v1" }));
              }
            }
          }
        });
      });
      await new Promise<void>((resolve) => server.listen(sockPath, resolve));
      await writeFile(
        join(nexusHome, "gateway-stream-endpoint.json"),
        JSON.stringify({ path: sockPath, token: "late-token", daemonBootId: "late-daemon" }),
        { mode: 0o600 },
      );
      return {
        hellos,
        hasObserver: () =>
          Boolean(
            hookPeer &&
              !hookPeer.destroyed &&
              hellos.some(
                (h) =>
                  h.hooks?.events?.includes("agent.output") &&
                  h.hooks?.events?.includes("agent.output.observeOnly") &&
                  !h.hooks?.events?.includes("agent.output.probeOwner"),
              ),
          ),
        emitToolCall: (id: string) => {
          expect(hookPeer?.destroyed).toBe(false);
          hookPeer!.write(
            encodeFrame({
              t: "agent.hook",
              event: {
                protocol: "nexus.agent-hook/v1",
                invocationId: `inv_${id}`,
                binding: { agentId: "a_1", runtimeId: "rt_1", sessionId: "s_1" },
                document: {
                  kind: "tool_call",
                  data: { id, tool: "Bash", status: "completed", input: { command: "pwd" } },
                },
              },
            }),
          );
        },
        close: async () => {
          resetSharedDaemonPushConnectorForTests();
          for (const socket of sockets) socket.destroy();
          await new Promise<void>((resolve) => server.close(() => resolve()));
        },
      };
    };

    const writeToolHook = async (nexusHome: string, logFile: string) => {
      const hooksDir = join(nexusHome, "gateway", "hooks.d");
      await mkdir(hooksDir, { recursive: true });
      await writeFile(
        join(hooksDir, "observe.mjs"),
        [
          "import { appendFileSync } from 'node:fs';",
          "let raw = '';",
          "for await (const chunk of process.stdin) raw += chunk;",
          "const parsed = JSON.parse(raw);",
          `appendFileSync(${JSON.stringify(logFile)}, JSON.stringify(parsed.toolCall ?? parsed) + '\\n');`,
          "process.stdout.write(JSON.stringify({ ok: true }));",
        ].join("\n"),
      );
      await writeFile(
        join(hooksDir, "observe.toml"),
        [
          "version = 1",
          'id = "observe-tools"',
          'event = "tool_calls"',
          "timeout_ms = 5000",
          'on_failure = "continue"',
          "[handler]",
          'kind = "local"',
          'entry = "observe.mjs"',
          'run = ["node", "{entry}"]',
        ].join("\n"),
      );
    };

    const prevHome = process.env.NEXUS_HOME;
    try {
      // Sub-case 1: Probe takeover after missing manifest at boot -> daemon appears ->
      // releaseRecorderAgentHookOwnership() resolves live connector and delivers once.
      const takeoverHome = await mkdtemp(join(tmpdir(), "gw-hooks-late-takeover-"));
      const takeoverDb = await createGatewayStore({ url: `file:${join(takeoverHome, "gateway.db")}` });
      await applyDurableHooksTestSchema(takeoverDb);
      const takeoverLog = join(takeoverHome, "tool-calls.log");
      await writeToolHook(takeoverHome, takeoverLog);
      process.env.NEXUS_HOME = takeoverHome;
      resetSharedDaemonPushConnectorForTests();
      expect(sharedDaemonPushConnector()).toBeUndefined();

      const liveResolve = () =>
        sharedDaemonPushConnector() as unknown as GatewayHookConnection | undefined;
      const takeoverSvc = await createGatewayHookService({
        db: takeoverDb,
        nexusHome: takeoverHome,
        resolveConnection: liveResolve,
        recorderOwnsAgentHook: true,
        toolCallsAttachRetryMs: 20,
      });
      let takeoverDaemon: Awaited<ReturnType<typeof startMockDaemon>> | undefined;
      try {
        takeoverDaemon = await startMockDaemon(takeoverHome);
        await new Promise((r) => setTimeout(r, 50));
        expect(takeoverDaemon.hellos).toHaveLength(0);

        takeoverSvc.releaseRecorderAgentHookOwnership();
        await waitFor(() => takeoverDaemon!.hasObserver());
        takeoverDaemon.emitToolCall("tc_late_takeover");
        await waitFor(async () => (await readDeliveredLines(takeoverLog)).length === 1);
        await new Promise((r) => setTimeout(r, 60));
        expect(await readDeliveredLines(takeoverLog)).toHaveLength(1);
      } finally {
        await takeoverSvc.close();
        await takeoverDaemon?.close();
        takeoverDb.close();
        await removeTempPath(takeoverHome, { recursive: true });
      }

      // Sub-case 2: Explicit read-only (NEXUS_DAEMON_PACT_RECORDER=1) with missing manifest at
      // boot -> daemon appears later -> retry loop attaches automatically and delivers once.
      const explicitHome = await mkdtemp(join(tmpdir(), "gw-hooks-late-explicit-"));
      const explicitDb = await createGatewayStore({ url: `file:${join(explicitHome, "gateway.db")}` });
      await applyDurableHooksTestSchema(explicitDb);
      const explicitLog = join(explicitHome, "tool-calls.log");
      await writeToolHook(explicitHome, explicitLog);
      process.env.NEXUS_HOME = explicitHome;
      resetSharedDaemonPushConnectorForTests();
      expect(sharedDaemonPushConnector()).toBeUndefined();
      const owns = await recorderOwnsAgentHook(explicitHome, { NEXUS_DAEMON_PACT_RECORDER: "1" });
      expect(owns).toBe(false);

      const explicitSvc = await createGatewayHookService({
        db: explicitDb,
        nexusHome: explicitHome,
        resolveConnection: liveResolve,
        recorderOwnsAgentHook: owns,
        toolCallsAttachRetryMs: 20,
      });
      let explicitDaemon: Awaited<ReturnType<typeof startMockDaemon>> | undefined;
      try {
        await new Promise((r) => setTimeout(r, 60));
        explicitDaemon = await startMockDaemon(explicitHome);
        await waitFor(() => explicitDaemon!.hasObserver());
        explicitDaemon.emitToolCall("tc_late_explicit");
        await waitFor(async () => (await readDeliveredLines(explicitLog)).length === 1);
        await new Promise((r) => setTimeout(r, 60));
        expect(await readDeliveredLines(explicitLog)).toHaveLength(1);
      } finally {
        await explicitSvc.close();
        await explicitDaemon?.close();
        explicitDb.close();
        await removeTempPath(explicitHome, { recursive: true });
      }

      // Sub-case 3: Retry timer cancels cleanly on close() with zero post-close polls.
      const cancelHome = await mkdtemp(join(tmpdir(), "gw-hooks-cancel-retry-"));
      const cancelDb = await createGatewayStore({ url: `file:${join(cancelHome, "gateway.db")}` });
      await applyDurableHooksTestSchema(cancelDb);
      await writeToolHook(cancelHome, join(cancelHome, "tool-calls.log"));
      let resolveCalls = 0;
      const cancelSvc = await createGatewayHookService({
        db: cancelDb,
        nexusHome: cancelHome,
        resolveConnection: () => {
          resolveCalls += 1;
          return undefined;
        },
        recorderOwnsAgentHook: false,
        toolCallsAttachRetryMs: 20,
      });
      try {
        await waitFor(() => resolveCalls >= 2);
        await cancelSvc.close();
        const countAtClose = resolveCalls;
        await new Promise((r) => setTimeout(r, 100));
        expect(resolveCalls).toBe(countAtClose);
      } finally {
        cancelDb.close();
        await removeTempPath(cancelHome, { recursive: true });
      }
    } finally {
      resetSharedDaemonPushConnectorForTests();
      if (prevHome === undefined) delete process.env.NEXUS_HOME;
      else process.env.NEXUS_HOME = prevHome;
    }
  });
});
