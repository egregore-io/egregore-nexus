import type { QueuedModelSwitchParams, RuntimeModelReport } from "@shared/types";
import { z } from "zod";
import type { GatewayCallerIdentity } from "../api/http";
import { callDaemonQuery, DaemonIpcError } from "../daemon/ipc";
import { daemonQueryCaller, type CommandIngressOptions } from "../command/ingress";

export interface AcpBinding { agentId: string; sessionId: string }
export interface SessionAcpBackend {
  state(binding: AcpBinding, caller: GatewayCallerIdentity, signal: AbortSignal): Promise<unknown>;
  call(binding: AcpBinding, method: string, params: Record<string, unknown>, caller: GatewayCallerIdentity, signal: AbortSignal): Promise<unknown>;
}

/** The transport forwards ACP configuration verbatim; it never owns a provider catalog. */
export function createSessionAcpBackend(options: CommandIngressOptions = {}): SessionAcpBackend {
  async function query(method: string, params: unknown, caller: GatewayCallerIdentity, signal: AbortSignal) {
    signal.throwIfAborted();
    const identity = await daemonQueryCaller(caller, options, signal);
    signal.throwIfAborted();
    const result = await callDaemonQuery(method, params, identity, {
      ...(options.nexusHome ? { nexusHome: options.nexusHome } : {}),
      timeoutMs: options.timeoutMs ?? 30_000, signal,
    });
    signal.throwIfAborted();
    return result;
  }
  return {
    state: (binding, caller, signal) => query("agent.acp.state", { agentId: binding.agentId, expectedSessionId: binding.sessionId }, caller, signal),
    call: (binding, method, params, caller, signal) => query("agent.acp.call", { agentId: binding.agentId, expectedSessionId: binding.sessionId, method, params }, caller, signal),
  };
}

const object = z.record(z.string(), z.unknown());
const nativeSession = object.refine(value => typeof value.sessionId === "string" && value.sessionId.length > 0);
export const QUEUE_MODEL_SWITCH = "_nexus/session/queue_model_switch";
export const SESSION_FORK = "session/fork";
export const NEXUS_SESSION_FORK = "_nexus/session/fork";
export const NEXUS_SESSION_REWIND = "_nexus/session/rewind";
export const NEXUS_SESSION_BACKGROUND_TASK = "_nexus/session/background_task";
export const NEXUS_SESSION_BACKGROUND_TASKS_LIST = "_nexus/session/background_tasks/list";
export const NEXUS_SESSION_BACKGROUND_TASKS_FOREGROUND = "_nexus/session/background_tasks/foreground";
export const NEXUS_SESSION_BACKGROUND_TASKS_STOP = "_nexus/session/background_tasks/stop";
const backgroundCapabilitiesSchema = z.object({
  canBackground: z.boolean(),
  canList: z.boolean(),
  canForeground: z.boolean(),
  canStop: z.boolean(),
  backgroundReason: z.string().nullable().optional(),
  foregroundReason: z.string().nullable().optional(),
  stopReason: z.string().nullable().optional(),
}).passthrough();
const historyCapabilitiesSchema = z.object({
  canFork: z.boolean(),
  canRewind: z.boolean(),
  forkReason: z.string().nullable().optional(),
  rewindReason: z.string().nullable().optional(),
  restoresFiles: z.boolean(),
  granularity: z.enum(["message", "turn"]),
  rewindInPlace: z.boolean().optional(),
}).passthrough();
const effortAvailabilitySchema = z.enum(["available", "unavailable", "unsupported"]);
const catalogEffortAvailabilitySchema = z.enum(["available", "unavailable"]);
const catalogSchema = z.object({
  source: z.string().min(1),
  effortAvailability: catalogEffortAvailabilitySchema.optional(),
  effortReason: z.string().nullable().optional(),
  options: z.array(z.object({
    modelId: z.string().min(1),
    name: z.string(),
    description: z.string().optional(),
    resolvedModelId: z.string().min(1).optional(),
    efforts: z.array(z.string()),
    effortAvailability: effortAvailabilitySchema.optional(),
    alias: z.boolean().optional(),
  }).passthrough()),
}).passthrough();
const switchToken = z.string().min(1).refine(value =>
  !/[\p{White_Space}\p{Cc}\p{Cs}]/u.test(value) && new TextEncoder().encode(value).length <= 1024);
const switchParams: z.ZodType<QueuedModelSwitchParams> = z.object({
  sessionId: z.string().min(1), modelId: switchToken, effort: switchToken.optional(),
}).strict();
const reportedModel = z.object({
  kind: z.enum(["configured", "responseReported"]), modelId: z.string().min(1), source: z.string().min(1),
  observedAt: z.number().int().safe(), effort: z.string().optional(), choiceId: z.string().min(1).optional(),
}).passthrough();
const stateSchema = z.object({
  version: z.literal(1), binding: z.object({ agentId: z.string().min(1), runtimeId: z.string().min(1), sessionId: z.string().min(1) }),
  backend: z.enum(["acp", "headed", "unsupported"]), revision: z.number().int().nonnegative().max(Number.MAX_SAFE_INTEGER),
  initialize: object.nullable(), session: nativeSession.nullable(), methods: z.array(z.string()),
  nativeSessionId: z.string().min(1).nullish(), modelCatalog: catalogSchema.nullish(), reportedActive: reportedModel.nullish(), reason: z.string().nullish(), modelSwitch: object.nullish(),
  historyCapabilities: historyCapabilitiesSchema.nullish(),
  backgroundCapabilities: backgroundCapabilitiesSchema.nullish(),
  // Core's live managed-connection incarnation: string when live, null when none, absent for
  // non-engine adapters. Only an exact string equal to captured evidence proves currency.
  nativeConnection: z.string().min(1).max(256).nullable().optional(),
}).passthrough();

export function parseSessionAcpState(value: unknown, binding: AcpBinding) {
  const parsed = stateSchema.parse(value);
  if (parsed.binding.agentId !== binding.agentId || parsed.binding.sessionId !== binding.sessionId) {
    throw new Error("ACP state binding mismatch");
  }
  return parsed;
}

const MODEL_SWITCH_FAILURE_MESSAGES: Record<string, string> = {
  native_binding_changed: "Session restarted or changed before the model switch completed.",
  native_composer_not_ready: "Agent terminal composer was not ready for a model switch.",
  native_composer_changed: "Terminal input changed before the model switch could be sent.",
  native_model_command_canceled: "Model switch command was canceled in the terminal.",
  native_model_command_not_visible: "Harness did not display the /model command.",
  native_model_confirmation_lost: "Could not confirm the model change in the terminal.",
  native_model_picker_canceled: "Model picker was dismissed before confirming.",
  native_model_confirmation_timeout: "Timed out waiting for the harness to confirm the model switch.",
  native_model_rejected: "Harness rejected the requested model.",
  native_model_outcome_unknown: "Model switch outcome could not be confirmed.",
  native_turn_still_open: "Agent is still busy with a turn; try again when idle.",
  native_turn_unknown: "Agent state is not yet known after restart; send it a message first.",
  native_hook_unobserved: "Agent hook log has not been observed yet; try again in a moment.",
  native_hook_advanced: "Agent activity just updated; retry the model switch.",
  native_turn_ambiguous: "Agent turn state is ambiguous; wait for the current turn to settle.",
  native_awaiting_submit: "Agent is still submitting a prompt; try again when idle.",
  native_input_lane_busy: "Agent terminal input is currently busy; try again in a moment.",
};

export function formatModelSwitchFailureMessage(reason: string): string {
  const trimmed = reason.trim();
  if (!trimmed) return "Model switch failed.";
  const mapped = MODEL_SWITCH_FAILURE_MESSAGES[trimmed];
  if (mapped) return mapped;
  // Pass through already human-readable provider/harness messages verbatim.
  if (/\s/.test(trimmed)) return trimmed;
  return trimmed.replace(/^native_/, "").replace(/_/g, " ");
}

function enrichOutcomeFact(fact: unknown): unknown {
  if (!fact || typeof fact !== "object" || Array.isArray(fact)) return fact;
  const obj = fact as Record<string, unknown>;
  if (typeof obj.message === "string") return fact;
  const code =
    typeof obj.stageGuard === "string" && obj.stageGuard.trim()
      ? obj.stageGuard
      : typeof obj.reason === "string" && obj.reason.trim()
        ? obj.reason
        : null;
  if (!code) return fact;
  return {
    ...obj,
    message: formatModelSwitchFailureMessage(code),
  };
}

function enrichModelSwitch(raw: Record<string, unknown> | null | undefined): Record<string, unknown> | null | undefined {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return raw;
  let next: Record<string, unknown> = raw;
  for (const key of ["rejected", "notSent", "unconfirmed"] as const) {
    if (key in raw && raw[key] !== undefined && raw[key] !== null) {
      const enriched = enrichOutcomeFact(raw[key]);
      if (enriched !== raw[key]) {
        if (next === raw) next = { ...raw };
        next[key] = enriched;
      }
    }
  }
  return next;
}

export function projectSessionModels(value: ReturnType<typeof parseSessionAcpState>, storedReport?: { report?: RuntimeModelReport; reason?: string }) {
  const report = storedReport?.report;
  const configOptions = Array.isArray(value.session?.configOptions) ? value.session.configOptions : [];
  const selectors = configOptions.filter((option): option is Record<string, unknown> =>
    option !== null && typeof option === "object" && !Array.isArray(option) && option.category === "model");
  const hasThoughtLevelSelector = configOptions.some((option): option is Record<string, unknown> =>
    option !== null && typeof option === "object" && !Array.isArray(option) && option.category === "thought_level");
  const legacy = value.session?.models;
  const storedBackend =
    report?.backend === "claude.transcript" ||
    report?.backend === "antigravity.transcript" ||
    report?.backend === "codex.appserver";
  // T-1763: prefer the harness's selected (`configured`) model over per-response fallback
  // whenever `configured` is observed (statusLine / Codex thread / ACP config).
  const kind = !storedBackend
    ? undefined
    : report?.configured?.status === "observed"
      ? "configured"
      : report?.backend === "codex.appserver"
        ? "configured"
        : "responseReported";
  const slot = kind && report?.[kind];
  const observation = report?.observerActive && slot?.status === "observed" ? slot.observation : undefined;
  // Old peers omit nativeSessionId. An explicit null means the current native root is unknown.
  const sameRoot = value.nativeSessionId === undefined || (value.nativeSessionId !== null &&
    value.nativeSessionId === observation?.nativeSessionId);
  const stored = observation && sameRoot ? { kind, ...observation } : null;
  const headed = value.backend === "headed";
  const modelCatalog = headed ? value.modelCatalog : undefined;
  const native = headed ? value.reportedActive : undefined;
  const reportedActive = native ?? stored;
  const unverified = value.backend === "acp" && value.reason === "native_model_configuration_unverified";
  const available = !unverified && (headed ? Boolean(modelCatalog?.options.length && value.methods.includes(QUEUE_MODEL_SWITCH)) : Boolean(selectors.length || legacy));
  const unavailable = unverified || (headed && Boolean(value.reason || modelCatalog));
  const effortAvailability: "available" | "unavailable" | "unsupported" = headed
    ? (available && modelCatalog?.effortAvailability === "available" ? "available" : "unavailable")
    : value.backend === "acp"
      ? (hasThoughtLevelSelector ? "available" : "unavailable")
      : "unavailable";
  return {
    version: 1, binding: value.binding, backend: value.backend, revision: value.revision,
    availability: available ? "available" : unavailable ? "unavailable" : "unsupported",
    effortAvailability,
    reason: available ? null : value.reason ?? (headed && !modelCatalog ? "headed_config_unsupported" : "native_model_catalog_unavailable"),
    ...(modelCatalog ? { modelCatalog } : {}),
    ...(headed && value.modelSwitch !== undefined ? { modelSwitch: enrichModelSwitch(value.modelSwitch) } : {}),
    configOptions, selectors,
    configured: selectors.map(option => ({ configId: option.id, value: option.currentValue })),
    ...(legacy === undefined ? {} : { models: legacy }),
    // Configuration is not evidence of the model used to generate an actual response.
    reportedActive, methods: value.methods,
    ...(value.historyCapabilities ? { historyCapabilities: value.historyCapabilities } : {}),
    ...(value.backgroundCapabilities ? { backgroundCapabilities: value.backgroundCapabilities } : {}),
    ...(!reportedActive && storedReport?.reason ? { reportedActiveReason: storedReport.reason } : {}),
  };
}

export const ACP_CONFIG_METHODS = [
  "session/set_config_option",
  "session/set_mode",
  "session/cancel",
  QUEUE_MODEL_SWITCH,
  SESSION_FORK,
  NEXUS_SESSION_FORK,
  NEXUS_SESSION_REWIND,
  NEXUS_SESSION_BACKGROUND_TASK,
  NEXUS_SESSION_BACKGROUND_TASKS_LIST,
  NEXUS_SESSION_BACKGROUND_TASKS_FOREGROUND,
  NEXUS_SESSION_BACKGROUND_TASKS_STOP,
] as const;
export const ACP_READ_METHODS = ["initialize", "_nexus/session/state"] as const;
const rpcId = z.union([z.string(), z.number().int().min(-Number.MAX_SAFE_INTEGER).max(Number.MAX_SAFE_INTEGER), z.null()]);
const rpcRequest = z.object({ jsonrpc: z.literal("2.0"), id: rpcId.optional(), method: z.string().min(1), params: object.optional() }).strict();

export class AcpRequestError extends Error {
  constructor(readonly code: number, message: string, readonly id: string | number | null = null) { super(message); }
}

export function parseAcpRequest(value: unknown, binding: AcpBinding) {
  const parsed = rpcRequest.safeParse(value);
  if (!parsed.success) throw new AcpRequestError(-32600, "invalid JSON-RPC request");
  const request = parsed.data;
  const id = request.id ?? null;
  if (![...ACP_READ_METHODS, ...ACP_CONFIG_METHODS].includes(request.method as any)) {
    throw new AcpRequestError(-32601, "ACP method is not supported by this configuration endpoint", id);
  }
  if (request.id === undefined && request.method !== "session/cancel") {
    throw new AcpRequestError(-32600, "this ACP method requires a request id", id);
  }
  const params = request.params ?? {};
  if (request.method === "initialize") {
    if (params.protocolVersion !== 1 || (params.clientCapabilities !== undefined &&
        (params.clientCapabilities === null || typeof params.clientCapabilities !== "object" || Array.isArray(params.clientCapabilities)))) {
      throw new AcpRequestError(-32602, "ACP protocolVersion 1 is required", id);
    }
  } else if (params.sessionId !== binding.sessionId) {
    throw new AcpRequestError(-32602, "sessionId must match the exact bound session", id);
  }
  if (request.method === QUEUE_MODEL_SWITCH && !switchParams.safeParse(params).success) {
    throw new AcpRequestError(-32602, "expected sessionId, modelId and optional effort", id);
  }
  if (request.method === "session/set_config_option") {
    const boolean = params.type === "boolean" && typeof params.value === "boolean";
    const select = (params.type === undefined || params.type === "select" || params.type === "value_id") && typeof params.value === "string";
    // Structural admission only: Core still certifies native initialize opt-in,
    // current primary ownership and the actually offered option/value type.
    if (typeof params.configId !== "string" || !params.configId || (!boolean && !select)) {
      throw new AcpRequestError(-32602, "configId and an explicit boolean or select value are required", id);
    }
  }
  if (request.method === "session/set_mode" && (typeof params.modeId !== "string" || !params.modeId)) {
    throw new AcpRequestError(-32602, "modeId is required", id);
  }
  if (
    request.method === NEXUS_SESSION_BACKGROUND_TASK &&
    params.toolCallId !== undefined &&
    (typeof params.toolCallId !== "string" || !params.toolCallId.trim())
  ) {
    throw new AcpRequestError(-32602, "toolCallId must be a non-empty string when provided", id);
  }
  if (
    (request.method === NEXUS_SESSION_BACKGROUND_TASKS_FOREGROUND ||
      request.method === NEXUS_SESSION_BACKGROUND_TASKS_STOP) &&
    (typeof params.taskId !== "string" || !params.taskId.trim())
  ) {
    throw new AcpRequestError(-32602, "taskId is required", id);
  }
  return { ...request, params };
}

export function acpInitialization(state: ReturnType<typeof parseSessionAcpState>) {
  return { protocolVersion: 1, agentCapabilities: {}, authMethods: [], agentInfo: { name: "nexus", version: "local-acp-config" },
    _meta: { nexus: { version: 1, binding: state.binding, backend: state.backend,
      methods: [...ACP_READ_METHODS, ...state.methods.filter(method => ACP_CONFIG_METHODS.includes(method as any))],
      nativeAgentCapabilities: state.initialize?.agentCapabilities ?? null,
      configOnly: true } } };
}

export function acpError(error: unknown, id: string | number | null = null) {
  if (error instanceof AcpRequestError) return { status: 400, body: { jsonrpc: "2.0", id: error.id, error: { code: error.code, message: error.message } } };
  if (error instanceof DaemonIpcError && error.code !== undefined) {
    return { status: 200, body: { jsonrpc: "2.0", id, error: { code: error.code, message: error.message, ...(error.data === undefined ? {} : { data: error.data }) } } };
  }
  return { status: 503, body: { jsonrpc: "2.0", id, error: { code: -32603, message: "ACP transport unavailable; mutation outcome may be unknown; not retried" } } };
}
