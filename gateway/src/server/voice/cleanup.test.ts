// @vitest-environment node
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { mkdtemp, mkdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { afterEach, describe, expect, it } from "vitest";

import { Kind, Locality, Tier } from "@shared/types";
import { handle } from "@server/api/router";
import type { ApiDeps, GatewayCallerIdentity } from "@server/api/http";
import { handleConversationPromptPost, PROMPT_EXCLUDED_BEFORE_SEND_HOOK_IDS } from "@server/httpApi/conversation.prompt";
import { createGatewayHookService } from "@server/hooks/service";
import { createGatewayStore } from "@server/store/client";
import { applyDurableHooksTestSchema } from "@server/hooks/test-fixtures/durableHooksSchema";
import {
  MAX_VOICE_TRANSCRIPT_LENGTH,
  buildVoiceCleanupMessages,
  resetVoiceCleanupCachesForTests,
  resolveCodexAuthCredentials,
  resolveVoiceCleanupModel,
  runVoiceCleanup,
} from "./cleanup";

const HUMAN_OPERATOR: GatewayCallerIdentity = {
  id: "local-operator",
  name: "Owner",
  project: "default",
  kind: Kind.Human,
  locality: Locality.Local,
  tier: Tier.Admin,
  scopes: ["admin:*"],
};

const REGULAR_AGENT: GatewayCallerIdentity = {
  id: "a_agent",
  agentId: "a_agent",
  name: "worker",
  project: "default",
  kind: Kind.Agent,
  locality: Locality.Local,
  tier: Tier.Agent,
};

const PRIVILEGED_AGENT: GatewayCallerIdentity = {
  id: "a_priv",
  agentId: "a_priv",
  name: "priv-agent",
  project: "default",
  kind: Kind.Agent,
  locality: Locality.Local,
  tier: Tier.Admin,
  scopes: ["admin:*"],
};

function makeDeps(overrides: Partial<ApiDeps> = {}): ApiDeps {
  return {
    db: async () => {
      throw new Error("read db must not be opened for voice cleanup");
    },
    ...overrides,
  };
}

async function startMockProxy(
  handler: (req: IncomingMessage, body: string, res: ServerResponse) => void,
): Promise<{ baseUrl: string; close: () => Promise<void> }> {
  const server = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on("data", (chunk: Buffer) => chunks.push(chunk));
    req.on("end", () => {
      handler(req, Buffer.concat(chunks).toString("utf8"), res);
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const addr = server.address();
  if (!addr || typeof addr === "string") throw new Error("failed to bind mock proxy");
  return {
    baseUrl: `http://127.0.0.1:${addr.port}/a/testroute/codex/v1`,
    close: () => new Promise<void>((resolve) => server.close(() => resolve())),
  };
}

afterEach(() => {
  resetVoiceCleanupCachesForTests();
});

describe("POST /api/v1/voice/cleanup — auth & validation", () => {
  it("refuses unauthenticated callers with 401 and regular/privileged agents with 403", async () => {
    let calls = 0;
    const deps = makeDeps({
      voiceCleanup: async (input) => {
        calls += 1;
        return {
          text: input.transcript,
          changed: false,
          skipped: false,
          reason: null,
          model: "gpt-6-luna",
          durationMs: 5,
        };
      },
    });

    const unauth = await handle(
      {
        method: "POST",
        path: "/api/v1/voice/cleanup",
        query: {},
        headers: {},
        body: { transcript: "hello world" },
      },
      deps,
    );
    expect(unauth.status).toBe(401);

    for (const agent of [REGULAR_AGENT, PRIVILEGED_AGENT]) {
      const denied = await handle(
        {
          method: "POST",
          path: "/api/v1/voice/cleanup",
          query: {},
          headers: {},
          caller: agent,
          body: { transcript: "hello world" },
        },
        deps,
      );
      expect(denied.status).toBe(403);
    }
    expect(calls).toBe(0);

    const allowed = await handle(
      {
        method: "POST",
        path: "/api/v1/voice/cleanup",
        query: {},
        headers: {},
        caller: HUMAN_OPERATOR,
        body: { transcript: "umm hello world" },
      },
      deps,
    );
    expect(allowed.status).toBe(200);
    expect(calls).toBe(1);
  });

  it("validates transcript non-empty and max 8192 chars with 400", async () => {
    const deps = makeDeps({
      voiceCleanup: async () => {
        throw new Error("should not be called");
      },
    });

    for (const badBody of [
      {},
      { transcript: "" },
      { transcript: "   \n\t  " },
      { transcript: "a".repeat(MAX_VOICE_TRANSCRIPT_LENGTH + 1) },
      { transcript: "ok", extraField: true },
    ]) {
      const res = await handle(
        {
          method: "POST",
          path: "/api/v1/voice/cleanup",
          query: {},
          headers: {},
          caller: HUMAN_OPERATOR,
          body: badBody,
        },
        deps,
      );
      expect(res.status).toBe(400);
    }
  });
});

describe("runVoiceCleanup — warm direct HTTP via Nexus proxy", () => {
  it("cleans transcript via SSE over mock proxy with ChatGPT OAuth headers and zero subprocesses", async () => {
    const seen: Array<{ path: string; headers: IncomingMessage["headers"]; body: Record<string, unknown> }> = [];
    const proxy = await startMockProxy((req, body, res) => {
      seen.push({ path: req.url ?? "", headers: req.headers, body: JSON.parse(body) });
      res.writeHead(200, { "content-type": "text/event-stream" });
      res.write('data: {"type":"response.output_text.delta","delta":"Make it "}\n\n');
      res.write('data: {"type":"response.output_text.delta","delta":"24."}\n\n');
      res.write('data: {"type":"response.output_text.done","text":"Make it 24."}\n\n');
      res.write('data: {"type":"response.completed","response":{"output":[{"content":[{"type":"output_text","text":"Make it 24."}]}]}}\n\n');
      res.end();
    });

    const codexHome = await mkdtemp(join(tmpdir(), "nexus-voice-codex-"));
    try {
      await writeFile(
        join(codexHome, "auth.json"),
        JSON.stringify({
          auth_mode: "chatgpt",
          tokens: {
            access_token: "test_secret_chatgpt_tok_999",
            account_id: "acct_test_123",
          },
        }),
      );
      await writeFile(
        join(codexHome, "models_cache.json"),
        JSON.stringify({
          models: [{ slug: "gpt-6.2-sol" }, { slug: "gpt-6-luna" }],
        }),
      );

      const env = {
        CODEX_HOME: codexHome,
        NEXUS_VOICE_CLEANUP_BASE_URL: proxy.baseUrl,
      };
      const creds = resolveCodexAuthCredentials(env);
      expect(creds).toEqual({
        mode: "chatgpt",
        bearerToken: "test_secret_chatgpt_tok_999",
        accountId: "acct_test_123",
      });
      expect(resolveVoiceCleanupModel("chatgpt", env)).toBe("gpt-6-luna");

      const result = await runVoiceCleanup(
        {
          transcript: "umm make it 42 sorry 24",
          context: { before: "Budget: ", after: " units", cue: "sorry" },
        },
        { env },
      );

      expect(result.text).toBe("Make it 24.");
      expect(result.changed).toBe(true);
      expect(result.skipped).toBe(false);
      expect(result.reason).toBeNull();
      expect(result.model).toBe("gpt-6-luna");
      expect(result.durationMs).toBeLessThan(1000);

      expect(seen).toHaveLength(1);
      const req0 = seen[0]!;
      expect(req0.path).toBe("/a/testroute/codex/v1/responses");
      expect(req0.headers.authorization).toBe("Bearer test_secret_chatgpt_tok_999");
      expect(req0.headers["chatgpt-account-id"]).toBe("acct_test_123");
      expect(req0.headers.originator).toBe("codex_cli_rs");
      expect(req0.body.model).toBe("gpt-6-luna");
      expect(req0.body.store).toBe(false);
      expect(req0.body.stream).toBe(true);
      expect(req0.body.reasoning).toEqual({ effort: "none" });
    } finally {
      await proxy.close();
      await rm(codexHome, { recursive: true, force: true });
    }
  });

  it("fails open without leaking secrets on timeout, proxy unavailability, XML tag leak, or runaway expansion", async () => {
    const raw = "umm check the build please";

    // 1. Missing credentials -> unconfigured
    const unconfigured = await runVoiceCleanup(
      { transcript: raw },
      {
        resolveCredentials: () => null,
        resolveProxyBaseUrl: async () => "http://127.0.0.1:9/v1",
      },
    );
    expect(unconfigured).toMatchObject({
      text: raw,
      changed: false,
      skipped: true,
      reason: "unconfigured",
      model: null,
    });

    // 2. Proxy unavailable -> proxy_unavailable (never falls back directly to internet)
    const noProxy = await runVoiceCleanup(
      { transcript: raw },
      {
        resolveCredentials: () => ({ mode: "chatgpt", bearerToken: "SECRET_SHOULD_NOT_LEAK" }),
        resolveProxyBaseUrl: async () => null,
      },
    );
    expect(noProxy).toMatchObject({
      text: raw,
      changed: false,
      skipped: true,
      reason: "proxy_unavailable",
    });
    expect(JSON.stringify(noProxy)).not.toContain("SECRET_SHOULD_NOT_LEAK");

    // 3. Timeout -> timeout
    const slowProxy = await startMockProxy((_req, _body, res) => {
      setTimeout(() => {
        if (!res.writableEnded) {
          res.writeHead(200, { "content-type": "application/json" });
          res.end(JSON.stringify({ output_text: "late" }));
        }
      }, 1500);
    });
    try {
      const timedOut = await runVoiceCleanup(
        { transcript: raw },
        {
          resolveCredentials: () => ({ mode: "api_key", bearerToken: "sk-test-secret" }),
          resolveProxyBaseUrl: async () => slowProxy.baseUrl,
          timeoutMs: 250,
        },
      );
      expect(timedOut).toMatchObject({
        text: raw,
        changed: false,
        skipped: true,
        reason: "timeout",
      });
      expect(JSON.stringify(timedOut)).not.toContain("sk-test-secret");
    } finally {
      await slowProxy.close();
    }

    // 4. XML tag leak -> invalid_output
    const leakyProxy = await startMockProxy((_req, _body, res) => {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ output_text: "<transcript>Check the build please.</transcript>" }));
    });
    try {
      const leaked = await runVoiceCleanup(
        { transcript: raw },
        {
          resolveCredentials: () => ({ mode: "api_key", bearerToken: "sk-test-secret" }),
          resolveProxyBaseUrl: async () => leakyProxy.baseUrl,
        },
      );
      expect(leaked).toMatchObject({
        text: raw,
        changed: false,
        skipped: true,
        reason: "invalid_output",
      });
    } finally {
      await leakyProxy.close();
    }
  });

  it("clamps context fields and escapes XML delimiters", () => {
    const { user } = buildVoiceCleanupMessages("say <tag> & ok", {
      before: "A".repeat(2000) + "TAIL",
      selection: "HEAD" + "B".repeat(2000),
      after: "AFTER" + "C".repeat(2000),
      cue: "sorry",
    });
    expect(user).toContain("say &lt;tag&gt; &amp; ok");
    expect(user).toContain("TAIL\n</composer_before>");
    expect(user).toContain("<composer_selection>\nHEAD");
    expect(user).toContain("<composer_after>\nAFTER");
  });
});

describe("Prompt ingress removes synchronous voice-cleanup while keeping other before_send hooks", () => {
  it("skips voice-cleanup during prompt Send while still executing sibling before_send hooks", async () => {
    const root = await mkdtemp(join(tmpdir(), "nexus-prompt-no-voice-hook-"));
    const hooksDir = join(root, "gateway", "hooks.d");
    const db = await createGatewayStore({ url: `file:${join(root, "gateway.db")}` });
    await applyDurableHooksTestSchema(db);
    try {
      await mkdir(hooksDir, { recursive: true });
      await writeFile(join(hooksDir, "entry.mjs"), "process.stdout.write('{}');\n");
      await writeFile(
        join(hooksDir, "voice-cleanup.toml"),
        [
          "version = 1",
          'id = "voice-cleanup"',
          'event = "before_send"',
          "order = 10",
          "[handler]",
          'kind = "local"',
          'entry = "entry.mjs"',
          'run = ["node", "{entry}"]',
        ].join("\n"),
      );
      await writeFile(
        join(hooksDir, "tagger.toml"),
        [
          "version = 1",
          'id = "tagger"',
          'event = "before_send"',
          "order = 20",
          "[handler]",
          'kind = "local"',
          'entry = "entry.mjs"',
          'run = ["node", "{entry}"]',
        ].join("\n"),
      );

      const ranHookIds: string[] = [];
      const service = await createGatewayHookService({
        db,
        nexusHome: root,
        runner: {
          async run(hook, invocation) {
            ranHookIds.push(hook.id);
            return {
              action: "continue",
              message: { body: `${invocation.message.body} [tagged]` },
            };
          },
        },
      });

      const observedOptions: Array<{ excludeHookIds?: readonly string[] } | undefined> = [];
      const forwardedTexts: string[] = [];
      const res = await handleConversationPromptPost(
        new Request("http://127.0.0.1:4100/api/conversation/prompt", {
          method: "POST",
          headers: {
            "content-type": "application/json",
            "x-nexus-operator-token": "nx_op_valid",
          },
          body: JSON.stringify({
            name: "PA",
            agentId: "a_pa",
            expectedSessionId: "s_pa",
            text: "hello already cleaned",
            metadata: { origin: "voice" },
          }),
        }),
        {
          env: { NEXUS_WEB_AUTH_MODE: "local" },
          verifyLocalOperatorToken: async (token: string) => token === "nx_op_valid",
          evaluateBeforeSend: (msg, evalId, opts) => {
            observedOptions.push(opts);
            return service.evaluateBeforeSend(msg, evalId, opts);
          },
          canonicalDb: () => db,
          commandIngress: {
            daemonEnqueue: async (_kind: string, params: unknown) => {
              const p = params as { text?: string };
              if (typeof p.text === "string") forwardedTexts.push(p.text);
              return {
                commandId: "cmd_fast_1",
                status: "pending",
                createdAt: Date.now(),
                revision: 1,
                seq: 1,
                sessionId: "s_pa",
              };
            },
          },
        },
      );

      expect(res.status).toBe(201);
      expect(observedOptions).toEqual([{ excludeHookIds: PROMPT_EXCLUDED_BEFORE_SEND_HOOK_IDS }]);
      expect(ranHookIds).toEqual(["tagger"]);
      expect(forwardedTexts).toEqual(["hello already cleaned [tagged]"]);
      await service.close();
    } finally {
      db.close();
      await rm(root, { recursive: true, force: true });
    }
  });
});
