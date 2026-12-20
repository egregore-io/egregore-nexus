// @vitest-environment node
import { describe, expect, it, vi } from "vitest";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { HOOK_EVENTS } from "./events";
import {
  ToolCallsHookDispatcher,
  redactHookSecretText,
  sanitizeToolCallInput,
  type ToolCallsHookPayload,
} from "./toolCalls";
import type { HookManifest, HookRegistrySnapshot } from "./types";
import { HotCacheStore } from "../recording/hotCacheSqlite";

function makeToolCallsHook(id = "observer-1", order = 10): HookManifest {
  return {
    version: 1,
    id,
    event: "tool_calls",
    order,
    timeoutMs: 2000,
    onFailure: "continue",
    enabled: true,
    manifestPath: `/tmp/${id}.toml`,
    handler: {
      kind: "local",
      entry: `/tmp/${id}.mjs`,
      entrypoint: "main",
      run: ["node", `/tmp/${id}.mjs`],
      passEnv: [],
    },
  };
}

function makeSnapshot(hooks: HookManifest[]): HookRegistrySnapshot {
  return {
    generation: "gen-1",
    hooks,
    createdAt: 1_700_000_000_000,
  };
}

describe("Gateway neutral tool_calls hooks.d seam", () => {
  it("registers tool_calls in canonical HOOK_EVENTS", () => {
    expect(HOOK_EVENTS).toContain("tool_calls");
  });

  it("redacts secrets and strictly allowlists input fields before any hook sees them", () => {
    const sanitized = sanitizeToolCallInput({
      input: {
        CommandLine:
          "curl -H 'Authorization: Bearer secret_abc123456' --token=ghp_1234567890abcdef1234 API_KEY=supersecret99 https://x.test?access_token=tok999",
        Path: "/work/internal-docs/plan.md",
        cwd: "/work",
        Content: "RAW PRIVATE FILE CONTENT THAT MUST NEVER REACH HOOKS",
        Replacement: "ALSO MUST NOT REACH HOOKS",
        extraSecret: "sk-live1234567890abcdef",
      },
    });
    expect(sanitized.path).toBe("/work/internal-docs/plan.md");
    expect(sanitized.cwd).toBe("/work");
    expect(sanitized.command).toBeDefined();
    expect(sanitized.command).not.toContain("secret_abc123456");
    expect(sanitized.command).not.toContain("ghp_1234567890abcdef1234");
    expect(sanitized.command).not.toContain("supersecret99");
    expect(sanitized.command).not.toContain("tok999");
    expect(Object.keys(sanitized).sort()).toEqual(["command", "cwd", "path"]);
    expect(JSON.stringify(sanitized)).not.toContain("RAW PRIVATE FILE CONTENT");
    expect(JSON.stringify(sanitized)).not.toContain("sk-live");
  });

  it("redacts PEM private keys and caps output length", () => {
    const pem = "-----BEGIN RSA PRIVATE KEY-----\nMIIEowIBAAKCAQEA\n-----END RSA PRIVATE KEY-----";
    expect(redactHookSecretText(pem, 100)).toBe("[REDACTED_PEM]");
    const long = "a".repeat(300);
    expect(redactHookSecretText(long, 50).length).toBe(50);
  });

  it("merges start + result frames per (sessionId, toolCallId) and dispatches redacted payload fail-open", async () => {
    let nowMs = 1_700_000_000_000;
    const seen: ToolCallsHookPayload[] = [];
    const runner = {
      run: vi.fn(async (hook: HookManifest, invocation: unknown) => {
        if (hook.id === "failing-hook") {
          throw new Error("boom");
        }
        seen.push(invocation as ToolCallsHookPayload);
        return { action: "continue" };
      }),
    };
    const dispatcher = new ToolCallsHookDispatcher({
      snapshot: () => makeSnapshot([makeToolCallsHook("failing-hook", 1), makeToolCallsHook("ok-hook", 2)]),
      runner,
      now: () => nowMs,
      resolveAgentMeta: async () => ({ agentName: "vector", harness: "claude", cwd: "/repo" }),
    });

    // Start frame with tool + command input
    await dispatcher.observeAgentHookEvent({
      protocol: "nexus.agent-hook/v1",
      invocationId: "inv_1",
      binding: { agentId: "a_vector", runtimeId: "rt_1", sessionId: "s_1" },
      document: {
        kind: "tool_call",
        data: {
          id: "tc_1",
          tool: "Bash",
          status: "in_progress",
          input: { command: "git commit -m 'T-1202 fix' --token=sk-1234567890abcd" },
        },
      },
    });
    expect(seen).toHaveLength(0);

    // Result frame 250ms later with stdout summary
    nowMs += 250;
    await dispatcher.observeAgentHookEvent({
      protocol: "nexus.agent-hook/v1",
      invocationId: "inv_2",
      binding: { agentId: "a_vector", runtimeId: "rt_1", sessionId: "s_1" },
      document: {
        kind: "tool_call",
        data: {
          id: "tc_1",
          status: "completed",
          content: "[feat/t1202-x-vector abc1234] T-1202 fix\nAuthorization: Bearer topsecret12345",
        },
      },
    });
    await dispatcher.settled();

    expect(seen).toHaveLength(1);
    const payload = seen[0]!;
    expect(payload.event).toBe("tool_calls");
    expect(payload.agentName).toBe("vector");
    expect(payload.harness).toBe("claude");
    expect(payload.tool).toBe("Bash");
    expect(payload.exitCode).toBe(0);
    expect(payload.durationMs).toBe(250);
    expect(payload.input.command).toContain("git commit -m 'T-1202 fix'");
    expect(payload.input.command).not.toContain("sk-1234567890abcd");
    expect(payload.output.summary).toContain("[feat/t1202-x-vector abc1234]");
    expect(payload.output.summary).not.toContain("topsecret12345");
    await dispatcher.close();
  });

  it("consumes tool_call events from shared HotCacheStore as a non-blocking sibling consumer", async () => {
    const dir = await mkdtemp(join(tmpdir(), "nexus-tool-calls-hc-"));
    const store = new HotCacheStore({ rootDir: dir });
    const seen: ToolCallsHookPayload[] = [];
    const dispatcher = new ToolCallsHookDispatcher({
      snapshot: () => makeSnapshot([makeToolCallsHook("hc-hook", 1)]),
      runner: {
        run: async (_hook, invocation) => {
          seen.push(invocation as unknown as ToolCallsHookPayload);
          return { action: "continue" };
        },
      },
      hotCache: store,
      resolveAgentMeta: async () => ({ agentName: "timber", harness: "codex", cwd: "/work" }),
    });
    try {
      await dispatcher.start();
      const laneKey = JSON.stringify(["a_timber", "s_timber"]);
      store.append({
        laneKey,
        eventKind: "tool_call",
        invocationId: "inv_hc_1",
        payload: Buffer.from(
          JSON.stringify({
            protocol: "nexus.agent-hook/v1",
            invocationId: "inv_hc_1",
            binding: { agentId: "a_timber", runtimeId: "rt_timber", sessionId: "s_timber" },
            document: {
              kind: "tool_call",
              data: {
                id: "tc_write_1",
                tool: "write_file",
                status: "completed",
                input: { path: "/work/internal-docs/notes.md", Content: "SECRET_BODY" },
                output: "wrote 42 bytes",
              },
            },
          }),
          "utf8",
        ),
      });
      await vi.waitFor(() => expect(seen).toHaveLength(1), { timeout: 3000 });
      expect(seen[0]!.tool).toBe("write_file");
      expect(seen[0]!.input.path).toBe("/work/internal-docs/notes.md");
      expect(JSON.stringify(seen[0])).not.toContain("SECRET_BODY");
    } finally {
      await dispatcher.close();
      store.close();
      await rm(dir, { recursive: true, force: true });
    }
  });

  it("extracts proxy model_traffic fallback (Anthropic & OpenAI) with redaction and dedupes against harness hooks", async () => {
    const seen: ToolCallsHookPayload[] = [];
    const dispatcher = new ToolCallsHookDispatcher({
      snapshot: () => makeSnapshot([makeToolCallsHook("proxy-fallback-hook", 1)]),
      runner: {
        run: async (_hook, invocation) => {
          seen.push(invocation as unknown as ToolCallsHookPayload);
          return { action: "continue" };
        },
      },
      resolveAgentMeta: async () => ({ agentName: "vector", harness: "claude", cwd: "/repo" }),
    });

    // 1. Anthropic Messages fallback: tool_use in response, tool_result in next request
    await dispatcher.observeModelTraffic({
      protocol: "anthropic.messages",
      direction: "response",
      agentId: "a_vector",
      sessionId: "s_claude",
      harness: "claude",
      body: {
        content: [
          {
            type: "tool_use",
            id: "toolu_01",
            name: "Bash",
            input: { command: "git commit -m 'T-1202 proxy' --token=sk-proxysecret99999" },
          },
        ],
      },
    });
    await dispatcher.observeModelTraffic({
      protocol: "anthropic.messages",
      direction: "request",
      agentId: "a_vector",
      sessionId: "s_claude",
      harness: "claude",
      body: {
        messages: [
          {
            role: "user",
            content: [
              {
                type: "tool_result",
                tool_use_id: "toolu_01",
                content: "[feat/t1202-proxy-vector 999aaaa] T-1202 proxy",
              },
            ],
          },
        ],
      },
    });
    await dispatcher.settled();
    expect(seen).toHaveLength(1);
    expect(seen[0]!.source).toBe("model_traffic_fallback");
    expect(seen[0]!.toolCallId).toBe("toolu_01");
    expect(seen[0]!.input.command).not.toContain("sk-proxysecret99999");

    // 2. Dedupe: if harness hook already emitted toolCallId "tc_dup", proxy fallback must NOT double-emit
    await dispatcher.observeAgentHookEvent({
      protocol: "nexus.agent-hook/v1",
      invocationId: "inv_dup_1",
      binding: { agentId: "a_vector", runtimeId: "rt_1", sessionId: "s_codex" },
      document: {
        kind: "tool_call",
        data: {
          id: "tc_dup",
          tool: "exec_command",
          status: "completed",
          input: { command: "git worktree add -b feat/t1202-wt-vector ../wt" },
          output: "Preparing worktree",
        },
      },
    });
    await dispatcher.settled();
    expect(seen).toHaveLength(2);
    expect(seen[1]!.source).toBe("harness_hook");

    // Same toolCallId arrives via OpenAI Responses proxy traffic -> must be deduped!
    await dispatcher.observeModelTraffic({
      protocol: "openai.responses",
      direction: "response",
      agentId: "a_vector",
      sessionId: "s_codex",
      harness: "codex",
      body: {
        output: [
          {
            type: "function_call",
            call_id: "tc_dup",
            name: "exec_command",
            arguments: JSON.stringify({ command: "git worktree add -b feat/t1202-wt-vector ../wt" }),
          },
        ],
      },
    });
    await dispatcher.observeModelTraffic({
      protocol: "openai.responses",
      direction: "request",
      agentId: "a_vector",
      sessionId: "s_codex",
      harness: "codex",
      body: {
        input: [
          {
            type: "function_call_output",
            call_id: "tc_dup",
            output: "Preparing worktree",
          },
        ],
      },
    });
    await dispatcher.settled();
    expect(seen).toHaveLength(2);
    await dispatcher.close();
  });
});
