/**
 * Neutral Gateway `tool_calls` hooks.d seam (T-898 observational tier).
 *
 * - Zero product logic: forwards only allowlisted, pre-redacted tool-call facts
 *   to registered `event = "tool_calls"` hooks.d handlers.
 * - Strictly observational (`on_failure = "continue"`), non-blocking, bounded LRU.
 * - Consumes canonical `agent.hook` `document.kind === "tool_call"` events from
 *   either the shared HotCacheStore (sibling non-blocking consumer) or direct
 *   observation when no recording consumer is attached.
 */
import { createHash } from "node:crypto";

import type { HookRunner } from "./engine";
import type { HookInvocation } from "./eventAdapter";
import type { HookManifest, HookRegistrySnapshot } from "./types";
import {
  HotCacheConsumerRunner,
  type HotCacheStore,
} from "../recording/hotCacheSqlite";
import { isPactRecordingLaneKey } from "../recording/hookService";

export const TOOL_CALLS_HOOK_EVENT = "tool_calls";
export const TOOL_CALLS_HOTCACHE_CONSUMER_ID = "tool-calls-hooks";
export const MAX_TOOL_COMMAND_CHARS = 240;
export const MAX_TOOL_PATH_CHARS = 512;
export const MAX_TOOL_OUTPUT_SUMMARY_CHARS = 512;

const MAX_TRACKED_TOOL_CALLS = 1024;
const MAX_PENDING_DISPATCHES = 64;

const PEM_BLOCK_RE =
  /-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----/gi;
const HEADER_SECRET_RE = /\b(Authorization|Cookie|Set-Cookie)\s*:\s*([^\r\n"']+)/gi;
const BEARER_RE = /\bBearer\s+[A-Za-z0-9._~+/=-]{6,}/gi;
const TOKEN_PREFIX_RE =
  /\b(?:sk-[A-Za-z0-9_-]{8,}|nx_[A-Za-z0-9_-]{8,}|ghp_[A-Za-z0-9]{12,}|gho_[A-Za-z0-9]{12,}|xoxb-[A-Za-z0-9-]{8,}|xoxp-[A-Za-z0-9-]{8,}|AIza[A-Za-z0-9_-]{16,}|AKIA[0-9A-Z]{16})\b/g;
const CLI_SECRET_FLAG_RE =
  /(--(?:token|password|passwd|secret|api[-_]?key|auth[-_]?token))(\s*=\s*|\s+)(\S+)/gi;
const ENV_SECRET_RE =
  /\b([A-Z0-9_]*(?:TOKEN|SECRET|PASSWORD|PASSWD|API_KEY|PRIVATE_KEY|AUTH_KEY|COOKIE)[A-Z0-9_]*)=([^\s"']+|"[^"]*"|'[^']*')/gi;
const QUERY_SECRET_RE =
  /([?&](?:token|key|sig|signature|secret|apikey|api_key|access_token)=)([^&\s"']+)/gi;

const TERMINAL_TOOL_STATUSES = new Set([
  "completed",
  "complete",
  "succeeded",
  "success",
  "ok",
  "done",
  "failed",
  "fail",
  "error",
  "cancelled",
  "canceled",
  "aborted",
  "denied",
  "rejected",
  "timeout",
]);

const FAILED_TOOL_STATUSES = new Set([
  "failed",
  "fail",
  "error",
  "cancelled",
  "canceled",
  "aborted",
  "denied",
  "rejected",
  "timeout",
]);

const ALLOWLISTED_COMMAND_KEYS = ["command", "cmd", "CommandLine", "command_line"] as const;
const ALLOWLISTED_PATH_KEYS = [
  "path",
  "file_path",
  "filePath",
  "target_file",
  "targetFile",
  "Path",
  "TargetFile",
  "filename",
] as const;
const ALLOWLISTED_CWD_KEYS = ["cwd", "workdir", "work_dir", "directory", "Directory"] as const;

export interface ToolCallAgentMeta {
  agentName?: string;
  harness?: string;
  cwd?: string;
}

export interface SanitizedToolCallInput {
  command?: string;
  path?: string;
  cwd?: string;
}

export interface SanitizedToolCallOutput {
  summary?: string;
  exitCode?: number;
}

export interface ToolCallsHookPayload {
  protocol: "nexus.hook/v1";
  event: "tool_calls";
  invocationId: string;
  timestampMs: number;
  agentId: string;
  agentName?: string;
  sessionId: string;
  runtimeId: string;
  harness: string | null;
  source: "harness_hook" | "model_traffic_fallback";
  cwd: string;
  toolCallId: string;
  tool: string;
  phase: "start" | "result";
  status: string;
  exitCode: number | null;
  durationMs: number | null;
  input: SanitizedToolCallInput;
  output: SanitizedToolCallOutput;
}

export interface ModelTrafficObservation {
  protocol: "anthropic.messages" | "openai.responses";
  direction: "request" | "response";
  agentId: string;
  sessionId: string;
  runtimeId?: string;
  harness?: string | null;
  cwd?: string;
  body: unknown;
}

/**
 * Extract neutral tool-call start/result records from raw Anthropic Messages or
 * OpenAI Responses proxy traffic (fallback tier when harness hooks don't emit).
 * All inputs/outputs are redacted and allowlisted downstream before any hook sees them.
 */
export function extractModelTrafficToolUpdates(
  obs: ModelTrafficObservation,
): Array<{
  id: string;
  tool?: string;
  status: "in_progress" | "completed" | "failed";
  input?: Record<string, unknown>;
  content?: string;
  isError?: boolean;
}> {
  const body = asRecord(obs.body);
  if (!body) return [];
  const updates: Array<{
    id: string;
    tool?: string;
    status: "in_progress" | "completed" | "failed";
    input?: Record<string, unknown>;
    content?: string;
    isError?: boolean;
  }> = [];

  if (obs.protocol === "anthropic.messages") {
    if (obs.direction === "response" && Array.isArray(body.content)) {
      for (const block of body.content) {
        const rec = asRecord(block);
        if (!rec || rec.type !== "tool_use") continue;
        const id = nonEmptyString(rec.id);
        const tool = nonEmptyString(rec.name);
        if (!id || !tool) continue;
        updates.push({
          id,
          tool,
          status: "in_progress",
          input: asRecord(rec.input),
        });
      }
    } else if (obs.direction === "request" && Array.isArray(body.messages)) {
      for (const msg of body.messages) {
        const mrec = asRecord(msg);
        if (!mrec || !Array.isArray(mrec.content)) continue;
        for (const block of mrec.content) {
          const rec = asRecord(block);
          if (!rec || rec.type !== "tool_result") continue;
          const id = nonEmptyString(rec.tool_use_id);
          if (!id) continue;
          const isError = rec.is_error === true;
          const content = extractOutputText({ content: rec.content });
          updates.push({
            id,
            status: isError ? "failed" : "completed",
            ...(content ? { content } : {}),
            isError,
          });
        }
      }
    }
  } else if (obs.protocol === "openai.responses") {
    if (obs.direction === "response" && Array.isArray(body.output)) {
      for (const item of body.output) {
        const rec = asRecord(item);
        if (!rec || (rec.type !== "function_call" && rec.type !== "custom_tool_call")) continue;
        const id = nonEmptyString(rec.call_id) ?? nonEmptyString(rec.id);
        const tool = nonEmptyString(rec.name);
        if (!id || !tool) continue;
        const input = extractInputObject({ arguments: rec.arguments ?? rec.input });
        updates.push({
          id,
          tool,
          status: "in_progress",
          ...(input ? { input } : {}),
        });
      }
    } else if (obs.direction === "request" && Array.isArray(body.input)) {
      for (const item of body.input) {
        const rec = asRecord(item);
        if (!rec || (rec.type !== "function_call_output" && rec.type !== "custom_tool_call_output")) continue;
        const id = nonEmptyString(rec.call_id) ?? nonEmptyString(rec.id);
        if (!id) continue;
        const isError = rec.status === "failed" || rec.is_error === true;
        const content = extractOutputText({ output: rec.output });
        updates.push({
          id,
          status: isError ? "failed" : "completed",
          ...(content ? { content } : {}),
          isError,
        });
      }
    }
  }
  return updates;
}

export function redactHookSecretText(text: string, maxLen: number): string {
  if (typeof text !== "string" || !text) return "";
  let out = text
    .replace(PEM_BLOCK_RE, "[REDACTED_PEM]")
    .replace(HEADER_SECRET_RE, (_, name: string) => `${name}: [REDACTED]`)
    .replace(BEARER_RE, "Bearer [REDACTED]")
    .replace(TOKEN_PREFIX_RE, "[REDACTED_TOKEN]")
    .replace(CLI_SECRET_FLAG_RE, (_, flag: string, sep: string) => `${flag}${sep}[REDACTED]`)
    .replace(ENV_SECRET_RE, (_, key: string) => `${key}=[REDACTED]`)
    .replace(QUERY_SECRET_RE, (_, prefix: string) => `${prefix}[REDACTED]`)
    .replace(/\s+/g, " ")
    .trim();
  if (maxLen > 0 && out.length > maxLen) {
    out = `${out.slice(0, Math.max(1, maxLen - 1)).trimEnd()}…`;
  }
  return out;
}

function nonEmptyString(value: unknown): string | undefined {
  if (typeof value !== "string") return undefined;
  const trimmed = value.trim();
  return trimmed.length > 0 ? trimmed : undefined;
}

function asRecord(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : undefined;
}

function firstStringField(
  obj: Record<string, unknown> | undefined,
  keys: readonly string[],
): string | undefined {
  if (!obj) return undefined;
  for (const key of keys) {
    const val = nonEmptyString(obj[key]);
    if (val !== undefined) return val;
  }
  return undefined;
}

function extractInputObject(data: Record<string, unknown>): Record<string, unknown> | undefined {
  const raw = data.input ?? data.rawInput ?? data.args ?? data.arguments;
  if (typeof raw === "string") {
    try {
      return asRecord(JSON.parse(raw));
    } catch {
      return undefined;
    }
  }
  return asRecord(raw);
}

function extractOutputText(data: Record<string, unknown>): string | undefined {
  const src = data.content !== undefined ? data.content : data.output !== undefined ? data.output : data.result;
  if (typeof src === "string") return src;
  if (Array.isArray(src)) {
    const parts: string[] = [];
    for (const item of src) {
      if (typeof item === "string") {
        parts.push(item);
      } else {
        const rec = asRecord(item);
        const txt = nonEmptyString(rec?.text) ?? nonEmptyString(rec?.output) ?? nonEmptyString(rec?.stdout);
        if (txt) parts.push(txt);
      }
      if (parts.join(" ").length > MAX_TOOL_OUTPUT_SUMMARY_CHARS * 2) break;
    }
    return parts.length > 0 ? parts.join("\n") : undefined;
  }
  const rec = asRecord(src);
  if (rec) {
    return (
      nonEmptyString(rec.stdout) ??
      nonEmptyString(rec.output) ??
      nonEmptyString(rec.text) ??
      nonEmptyString(rec.summary) ??
      nonEmptyString(rec.stderr)
    );
  }
  return undefined;
}

function extractExitCode(data: Record<string, unknown>, status: string | undefined): number | null {
  if (typeof data.exitCode === "number" && Number.isFinite(data.exitCode)) return data.exitCode;
  if (typeof data.exit_code === "number" && Number.isFinite(data.exit_code)) return data.exit_code;
  const outRec = asRecord(data.output) ?? asRecord(data.result);
  if (outRec) {
    if (typeof outRec.exitCode === "number" && Number.isFinite(outRec.exitCode)) return outRec.exitCode;
    if (typeof outRec.exit_code === "number" && Number.isFinite(outRec.exit_code)) return outRec.exit_code;
  }
  if (data.isError === true || data.is_error === true) return 1;
  if (status) {
    const lower = status.toLowerCase();
    if (FAILED_TOOL_STATUSES.has(lower)) return 1;
    if (TERMINAL_TOOL_STATUSES.has(lower)) return 0;
  }
  return null;
}

export function sanitizeToolCallInput(data: Record<string, unknown>): SanitizedToolCallInput {
  const inputObj = extractInputObject(data);
  const out: SanitizedToolCallInput = {};
  const rawCmd = firstStringField(inputObj, ALLOWLISTED_COMMAND_KEYS) ?? firstStringField(data, ALLOWLISTED_COMMAND_KEYS);
  if (rawCmd) {
    const redacted = redactHookSecretText(rawCmd, MAX_TOOL_COMMAND_CHARS);
    if (redacted) out.command = redacted;
  }
  const rawPath = firstStringField(inputObj, ALLOWLISTED_PATH_KEYS) ?? firstStringField(data, ALLOWLISTED_PATH_KEYS);
  if (rawPath) {
    const redacted = redactHookSecretText(rawPath, MAX_TOOL_PATH_CHARS);
    if (redacted) out.path = redacted;
  }
  const rawCwd = firstStringField(inputObj, ALLOWLISTED_CWD_KEYS) ?? firstStringField(data, ALLOWLISTED_CWD_KEYS);
  if (rawCwd) {
    const redacted = redactHookSecretText(rawCwd, MAX_TOOL_PATH_CHARS);
    if (redacted) out.cwd = redacted;
  }
  return out;
}

interface TrackedToolCall {
  startedAtMs: number;
  tool: string;
  cwd: string;
  input: SanitizedToolCallInput;
  emittedResult: boolean;
}

export interface ToolCallsHookDispatcherOptions {
  snapshot: () => HookRegistrySnapshot;
  runner: HookRunner;
  hotCache?: HotCacheStore;
  now?: () => number;
  resolveAgentMeta?: (agentId: string, sessionId: string) => Promise<ToolCallAgentMeta | undefined> | ToolCallAgentMeta | undefined;
}

/**
 * Neutral observational dispatcher for `event = "tool_calls"` hooks.d handlers.
 * Consumes `agent.hook` `tool_call` documents, merges start+result state per
 * `(sessionId, toolCallId)`, redacts and allowlists all fields, and invokes
 * enabled `tool_calls` hooks fail-open.
 */
export class ToolCallsHookDispatcher {
  readonly #snapshot: () => HookRegistrySnapshot;
  readonly #runner: HookRunner;
  readonly #hotCache?: HotCacheStore;
  readonly #now: () => number;
  readonly #resolveAgentMeta?: ToolCallsHookDispatcherOptions["resolveAgentMeta"];
  readonly #tracked = new Map<string, TrackedToolCall>();
  readonly #inFlight = new Set<Promise<void>>();
  #hotCacheConsumer?: HotCacheConsumerRunner;
  #closed = false;

  constructor(options: ToolCallsHookDispatcherOptions) {
    this.#snapshot = options.snapshot;
    this.#runner = options.runner;
    this.#hotCache = options.hotCache;
    this.#now = options.now ?? Date.now;
    this.#resolveAgentMeta = options.resolveAgentMeta;
  }

  hasEnabledHooks(): boolean {
    return this.#enabledHooks().length > 0;
  }

  async start(): Promise<void> {
    const hotCache = this.#hotCache;
    if (!hotCache || hotCache.isClosed || this.#hotCacheConsumer || this.#closed) return;
    this.#hotCacheConsumer = new HotCacheConsumerRunner({
      store: hotCache,
      spec: {
        id: TOOL_CALLS_HOTCACHE_CONSUMER_ID,
        blocking: false,
        lanes: isPactRecordingLaneKey,
      },
      flushIntervalMs: 0,
      onBatch: async ({ rows }) => {
        for (const row of rows) {
          if (this.#closed) return;
          let parsed: unknown;
          try {
            parsed = JSON.parse(row.payload.toString("utf8"));
          } catch {
            continue;
          }
          await this.observeAgentHookEvent(parsed);
        }
      },
    });
    await this.#hotCacheConsumer.start();
  }

  async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    if (this.#hotCacheConsumer) {
      await this.#hotCacheConsumer.stop().catch(() => undefined);
      this.#hotCacheConsumer = undefined;
    }
    await Promise.allSettled([...this.#inFlight]);
    this.#tracked.clear();
  }

  async settled(): Promise<void> {
    await Promise.allSettled([...this.#inFlight]);
  }

  async observeModelTraffic(obs: ModelTrafficObservation): Promise<void> {
    if (this.#closed) return;
    if (!this.hasEnabledHooks()) return;
    const updates = extractModelTrafficToolUpdates(obs);
    for (const upd of updates) {
      await this.#observeToolCallData(
        {
          agentId: obs.agentId,
          sessionId: obs.sessionId,
          runtimeId: obs.runtimeId ?? "",
          harness: obs.harness ?? null,
          cwd: obs.cwd ?? "",
        },
        upd as unknown as Record<string, unknown>,
        "model_traffic_fallback",
      );
    }
  }

  async observeAgentHookEvent(raw: unknown): Promise<void> {
    if (this.#closed) return;
    const hooks = this.#enabledHooks();
    if (hooks.length === 0) return;

    const ev = asRecord(raw);
    if (!ev) return;
    const doc = asRecord(ev.document);
    const binding = asRecord(ev.binding);
    if (!doc || !binding || doc.kind !== "tool_call") return;
    const data = asRecord(doc.data);
    if (!data) return;

    await this.#observeToolCallData(
      {
        agentId: nonEmptyString(binding.agentId) ?? "",
        sessionId: nonEmptyString(binding.sessionId) ?? "",
        runtimeId: nonEmptyString(binding.runtimeId) ?? "",
        harness: nonEmptyString(data.harness) ?? null,
        cwd: "",
      },
      data,
      "harness_hook",
    );
  }

  async #observeToolCallData(
    binding: {
      agentId: string;
      sessionId: string;
      runtimeId: string;
      harness: string | null;
      cwd: string;
    },
    data: Record<string, unknown>,
    source: "harness_hook" | "model_traffic_fallback",
  ): Promise<void> {
    const hooks = this.#enabledHooks();
    if (hooks.length === 0) return;

    const { agentId, sessionId, runtimeId } = binding;
    const toolCallId = nonEmptyString(data.id) ?? nonEmptyString(data.toolCallId);
    if (!sessionId || !toolCallId) return;

    const nowMs = this.#now();
    const key = `${sessionId}\0${toolCallId}`;
    const existing = this.#tracked.get(key);
    const inputPatch = sanitizeToolCallInput(data);
    const rawTool = nonEmptyString(data.tool) ?? nonEmptyString(data.name) ?? nonEmptyString(data.title);
    const tool = rawTool
      ? redactHookSecretText(rawTool, 128)
      : existing?.tool ?? "tool";
    const mergedInput: SanitizedToolCallInput = {
      ...(existing?.input ?? {}),
      ...inputPatch,
    };
    const mergedCwd = mergedInput.cwd ?? existing?.cwd ?? binding.cwd ?? "";

    const rawStatus = nonEmptyString(data.status);
    const hasOutput =
      data.content !== undefined ||
      data.output !== undefined ||
      data.result !== undefined ||
      data.isError !== undefined ||
      data.is_error !== undefined;
    const isTerminal =
      (rawStatus !== undefined && TERMINAL_TOOL_STATUSES.has(rawStatus.toLowerCase())) ||
      (hasOutput && rawStatus?.toLowerCase() !== "in_progress" && rawStatus?.toLowerCase() !== "running");

    const tracked: TrackedToolCall = {
      startedAtMs: existing?.startedAtMs ?? nowMs,
      tool,
      cwd: mergedCwd,
      input: mergedInput,
      emittedResult: existing?.emittedResult ?? false,
    };
    this.#remember(key, tracked);

    // Emit once on terminal completion (dedupes harness hooks vs model_traffic fallback by toolCallId).
    if (!isTerminal || tracked.emittedResult) return;
    tracked.emittedResult = true;

    let meta: ToolCallAgentMeta | undefined;
    if (this.#resolveAgentMeta) {
      try {
        meta = await this.#resolveAgentMeta(agentId, sessionId);
      } catch {
        meta = undefined;
      }
    }

    const effectiveStatus = rawStatus
      ? rawStatus.toLowerCase()
      : (data.isError === true || data.is_error === true ? "failed" : "completed");
    const exitCode = extractExitCode(data, effectiveStatus);
    const rawOutText = extractOutputText(data);
    const output: SanitizedToolCallOutput = {};
    if (rawOutText) {
      const redactedOut = redactHookSecretText(rawOutText, MAX_TOOL_OUTPUT_SUMMARY_CHARS);
      if (redactedOut) output.summary = redactedOut;
    }
    if (exitCode !== null) output.exitCode = exitCode;

    const invocationHash = createHash("sha256")
      .update(`tool_calls:${sessionId}:${toolCallId}:${effectiveStatus}`)
      .digest("hex")
      .slice(0, 24);
    const payload: ToolCallsHookPayload = {
      protocol: "nexus.hook/v1",
      event: TOOL_CALLS_HOOK_EVENT,
      invocationId: `hi_tc_${invocationHash}`,
      timestampMs: nowMs,
      agentId,
      ...(meta?.agentName ? { agentName: meta.agentName } : {}),
      sessionId,
      runtimeId,
      harness: meta?.harness ?? binding.harness ?? null,
      source,
      cwd: mergedCwd || (meta?.cwd ? redactHookSecretText(meta.cwd, MAX_TOOL_PATH_CHARS) : ""),
      toolCallId,
      tool,
      phase: "result",
      status: effectiveStatus,
      exitCode,
      durationMs: Math.max(0, nowMs - tracked.startedAtMs),
      input: mergedInput,
      output,
    };

    if (this.#inFlight.size >= MAX_PENDING_DISPATCHES) return;
    const task = this.#dispatchToHooks(hooks, payload);
    this.#inFlight.add(task);
    void task.finally(() => {
      this.#inFlight.delete(task);
    });
  }

  #enabledHooks(): HookManifest[] {
    return this.#snapshot().hooks.filter(
      (hook) => hook.enabled && hook.event === TOOL_CALLS_HOOK_EVENT,
    );
  }

  #remember(key: string, entry: TrackedToolCall): void {
    if (this.#tracked.has(key)) {
      this.#tracked.delete(key);
    } else if (this.#tracked.size >= MAX_TRACKED_TOOL_CALLS) {
      const oldest = this.#tracked.keys().next().value;
      if (oldest !== undefined) this.#tracked.delete(oldest);
    }
    this.#tracked.set(key, entry);
  }

  async #dispatchToHooks(
    hooks: readonly HookManifest[],
    payload: ToolCallsHookPayload,
  ): Promise<void> {
    for (const hook of hooks) {
      if (this.#closed) return;
      const invocation: HookInvocation = {
        protocol: "nexus.hook/v1",
        event: TOOL_CALLS_HOOK_EVENT,
        invocationId: `${payload.invocationId}:${hook.id}`,
        messageId: payload.toolCallId,
        timestampMs: payload.timestampMs,
        ...(payload as unknown as Record<string, unknown>),
      } as unknown as HookInvocation;
      try {
        await this.#runner.run(hook, invocation);
      } catch {
        // Strictly fail-open observational tier: never disrupt tool execution or Gateway.
      }
    }
  }
}
