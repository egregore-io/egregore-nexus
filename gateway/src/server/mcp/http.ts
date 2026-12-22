import { randomUUID } from "node:crypto";
import type {
  ApiDeps,
  ApiResponse,
  GatewayCallerIdentity,
  PrincipalScope,
} from "@server/api/http";
import { fail } from "@server/api/http";
import {
  MCP_CALL_SCOPE,
  principalHasMcpScope,
  principalHasScope,
  principalMeetsTier,
} from "@server/auth/principal";
import { COMMAND_KINDS } from "@server/command/ingress";
import { assertSendRequestBody } from "@server/messagePost/validate";
import { Tier, type Ack, type SendRequest } from "@shared/types";
import {
  McpHubUnavailableError,
  hubIdentityFor,
  hubOriginFor,
  type HubForwardedBusTool,
  type McpWireTool,
} from "./hubClient";
import { recordMcpDenial } from "./acl";

interface JsonRpcRequest {
  jsonrpc?: string;
  id?: unknown;
  method?: string;
  params?: unknown;
}

interface McpTool {
  name: HubForwardedBusTool;
  description: string;
  inputSchema: Record<string, unknown>;
  scope: PrincipalScope;
  tier?: Tier;
}

const BUILTIN_BUS_PROVIDER_ID = "nexus_bus";
const LOCAL_HUB_RETRY_DELAYS_MS = [100, 250, 500] as const;
const MAX_CACHED_LOCAL_DECISIONS = 2048;

/**
 * Last observed Hub grant decision per local `(agentId, providerId, toolId)`.
 * Ensures that if the Hub restarts mid-session, a local agent whose bus tool was explicitly
 * denied by the Hub stays denied while previously allowed local bus messaging degrades cleanly
 * after automatic reconnect retries instead of dying.
 */
const lastKnownLocalGrantDecisions = new Map<string, boolean>();
let localHubRetryDelaysMs: readonly number[] = LOCAL_HUB_RETRY_DELAYS_MS;

export function setLocalHubRetryDelaysForTests(delays: readonly number[] | undefined): void {
  localHubRetryDelaysMs = delays ?? LOCAL_HUB_RETRY_DELAYS_MS;
}

export function clearLocalHubGrantCacheForTests(): void {
  lastKnownLocalGrantDecisions.clear();
}

function cacheLocalGrantDecision(key: string, allowed: boolean): void {
  if (lastKnownLocalGrantDecisions.has(key)) {
    lastKnownLocalGrantDecisions.delete(key);
  } else if (lastKnownLocalGrantDecisions.size >= MAX_CACHED_LOCAL_DECISIONS) {
    const oldest = lastKnownLocalGrantDecisions.keys().next().value;
    if (oldest !== undefined) lastKnownLocalGrantDecisions.delete(oldest);
  }
  lastKnownLocalGrantDecisions.set(key, allowed);
}

const TOOLS: McpTool[] = [
  {
    name: "dm",
    description: "Send a private direct message to another agent or human by name.",
    scope: "message:send",
    inputSchema: {
      type: "object",
      required: ["to", "message"],
      properties: {
        to: { type: "string" },
        message: { type: "string" },
        summary: { type: "string" },
      },
    },
  },
  {
    name: "post",
    description: "Post a message to a named thread.",
    scope: "message:send",
    inputSchema: {
      type: "object",
      required: ["thread", "message"],
      properties: {
        thread: { type: "string" },
        message: { type: "string" },
        summary: { type: "string" },
      },
    },
  },
  {
    name: "reply",
    description: "Reply into the current conversation context.",
    scope: "message:send",
    inputSchema: {
      type: "object",
      required: ["message"],
      properties: {
        message: { type: "string" },
        summary: { type: "string" },
      },
    },
  },
  {
    name: "publish",
    description: "Publish a message to a topic.",
    scope: "message:send",
    inputSchema: {
      type: "object",
      required: ["topic", "message"],
      properties: {
        topic: { type: "string" },
        message: { type: "string" },
        summary: { type: "string" },
      },
    },
  },
];

/** Network MCP JSON-RPC endpoint over the gateway Principal spine, authorized by the MCP Hub. */
export async function handleNetworkMcp(
  rpc: unknown,
  caller: GatewayCallerIdentity | undefined,
  deps: ApiDeps,
): Promise<ApiResponse> {
  if (!caller) return fail(401, "missing or invalid Principal");
  const req = rpcRequest(rpc);
  if (!req.method) return jsonRpcError(req.id, -32600, "missing method");

  switch (req.method) {
    case "initialize":
      return jsonRpcResult(req.id, {
        protocolVersion: "2024-11-05",
        serverInfo: { name: "nexus-gateway", version: "0.0.0" },
        capabilities: { tools: {} },
      });
    case "tools/list": {
      const [localTools, remoteHubTools] = await Promise.all([
        visibleBusTools(caller, deps),
        hubTools(caller, deps),
      ]);
      return jsonRpcResult(req.id, {
        tools: [...localTools, ...remoteHubTools],
      });
    }
    case "tools/call":
      return toolCall(req.id, req.params, caller, deps);
    default:
      return jsonRpcError(req.id, -32601, `method not found: '${req.method}'`);
  }
}

/**
 * Hub tools are namespaced `<provider>__<tool>`. The hub's own bus provider (bare names and
 * `nexus_bus__*` aliases) is left out: bus tools here are the Gateway's own, served locally
 * after Hub grant authorization.
 */
export function isHubToolName(name: string): boolean {
  return name.includes("__") && !name.startsWith("nexus_bus__") && !TOOLS.some((t) => t.name === name);
}

/** Split `<provider>__<tool>` wire tool name into Hub `(providerId, toolId)`. */
export function splitHubWireToolName(name: string): { providerId: string; toolId: string } | null {
  const sep = name.indexOf("__");
  if (sep <= 0 || sep + 2 >= name.length) return null;
  return { providerId: name.slice(0, sep), toolId: name.slice(sep + 2) };
}

/** Credential cap for hub tools: `mcp:call` at Agent tier. The Hub decides per tool. */
function mayCallHubTools(caller: GatewayCallerIdentity): boolean {
  return principalHasMcpScope(caller, MCP_CALL_SCOPE);
}

type HubAuthOutcome =
  | { status: "allow" }
  | { status: "deny"; reason: string }
  | { status: "unavailable"; timeout: boolean; message: string };

function isTransientHubError(err: unknown): boolean {
  return err instanceof McpHubUnavailableError
    && (err.reason === "unreachable" || err.reason === "timeout");
}

function sleepMs(ms: number): Promise<void> {
  if (ms <= 0) return Promise.resolve();
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/**
 * Authorize `(caller, providerId, toolId)` strictly against the Nexus MCP Hub (`grants.check`
 * or `grants.verify_forward`).
 *
 * Continuity vs fail-closed rule (Grants Slice 2):
 * - Remote callers (`origin === "remote"`) ALWAYS fail closed when the Hub is unavailable.
 * - Explicit forward-proof verification (`forwardProof` supplied) ALWAYS fails closed if the
 *   proof is invalid, mismatched, denied, or the Hub cannot verify it.
 * - Local callers on bus tools (`nexus_bus`) automatically retry/reconnect across transient
 *   Hub restarts; if the Hub remains unreachable after retries, previously denied calls stay
 *   denied while non-denied local agent messaging degrades cleanly rather than dying.
 */
async function authorizeWithHub(
  caller: GatewayCallerIdentity,
  providerId: string,
  toolId: string,
  deps: ApiDeps,
  options: {
    forwardProof?: string;
    isBusTool?: boolean;
    retryOnLocalRestart?: boolean;
  } = {},
): Promise<HubAuthOutcome> {
  const origin = hubOriginFor(caller);
  const isLocal = origin === "local";
  const identity = hubIdentityFor(caller);
  const cacheKey = `${identity.agentId}\0${providerId}\0${toolId}`;

  if (!deps.mcpHub) {
    if (options.forwardProof || !isLocal || !options.isBusTool) {
      return { status: "unavailable", timeout: false, message: "MCP hub is not configured or not running" };
    }
    if (lastKnownLocalGrantDecisions.get(cacheKey) === false) {
      return { status: "deny", reason: "cached_hub_deny" };
    }
    return { status: "allow" };
  }

  const runOnce = async (): Promise<HubAuthOutcome> => {
    if (options.forwardProof && options.isBusTool) {
      const verified = await deps.mcpHub!.verifyForwardGrant(
        options.forwardProof,
        toolId as HubForwardedBusTool,
      );
      if (!verified.valid) {
        return { status: "deny", reason: verified.reason ?? "invalid_forward_proof" };
      }
      if (caller.agentId && verified.caller?.agentId && verified.caller.agentId !== caller.agentId) {
        return { status: "deny", reason: "forward_proof_caller_mismatch" };
      }
      if (!verified.allowed) {
        if (isLocal) cacheLocalGrantDecision(cacheKey, false);
        return { status: "deny", reason: verified.reason ?? "hub_grant_denied" };
      }
      if (isLocal) cacheLocalGrantDecision(cacheKey, true);
      return { status: "allow" };
    }

    const decision = await deps.mcpHub!.checkToolGrant(identity.agentId, providerId, toolId, origin);
    if (isLocal) cacheLocalGrantDecision(cacheKey, decision.allowed);
    if (!decision.allowed) {
      return { status: "deny", reason: decision.reason ?? "hub_grant_denied" };
    }
    return { status: "allow" };
  };

  const maxRetries = isLocal && options.retryOnLocalRestart ? localHubRetryDelaysMs.length : 0;
  let lastErr: unknown;
  for (let attempt = 0; attempt <= maxRetries; attempt++) {
    try {
      return await runOnce();
    } catch (err) {
      lastErr = err;
      if (attempt < maxRetries && isTransientHubError(err)) {
        await sleepMs(localHubRetryDelaysMs[attempt]!);
        continue;
      }
      break;
    }
  }

  // Forward proofs and remote callers ALWAYS fail closed.
  if (!isLocal || options.forwardProof || !options.isBusTool) {
    const timeout = lastErr instanceof McpHubUnavailableError && lastErr.reason === "timeout";
    const message = lastErr instanceof Error ? lastErr.message : "MCP hub grant check failed";
    return { status: "unavailable", timeout, message };
  }

  // Local bus continuity fallback when Hub is temporarily restarting: preserve any previously
  // observed explicit Hub deny, otherwise allow local bus messaging rather than killing it.
  if (lastKnownLocalGrantDecisions.get(cacheKey) === false) {
    return { status: "deny", reason: "cached_hub_deny" };
  }
  return { status: "allow" };
}

async function visibleBusTools(
  caller: GatewayCallerIdentity,
  deps: ApiDeps,
): Promise<Array<Omit<McpTool, "scope" | "tier">>> {
  const candidates = TOOLS.filter((tool) => allowed(caller, tool));
  if (candidates.length === 0) return [];
  const checks = await Promise.all(
    candidates.map(async (tool) => {
      const auth = await authorizeWithHub(caller, BUILTIN_BUS_PROVIDER_ID, tool.name, deps, {
        isBusTool: true,
        retryOnLocalRestart: false,
      });
      return auth.status === "allow" ? tool : null;
    }),
  );
  return checks
    .filter((tool): tool is McpTool => tool !== null)
    .map(({ scope: _scope, tier: _tier, ...tool }) => tool);
}

/**
 * Hub tools visible to `caller`: those the Hub lists AND authorizes via `grants.check`.
 * An absent or unreachable hub contributes none (fail closed).
 */
async function hubTools(caller: GatewayCallerIdentity, deps: ApiDeps): Promise<McpWireTool[]> {
  if (!deps.mcpHub || !mayCallHubTools(caller)) return [];
  let listed: McpWireTool[];
  try {
    listed = (await deps.mcpHub.listTools(caller)).filter((tool) => isHubToolName(tool.name));
  } catch {
    return [];
  }
  if (listed.length === 0) return [];
  const checked = await Promise.all(
    listed.map(async (tool) => {
      const split = splitHubWireToolName(tool.name);
      if (!split) return null;
      const auth = await authorizeWithHub(caller, split.providerId, split.toolId, deps, {
        isBusTool: false,
        retryOnLocalRestart: false,
      });
      return auth.status === "allow" ? tool : null;
    }),
  );
  return checked.filter((tool): tool is McpWireTool => tool !== null);
}

async function hubToolCall(
  id: unknown,
  name: string,
  record: Record<string, unknown>,
  caller: GatewayCallerIdentity,
  deps: ApiDeps,
): Promise<ApiResponse> {
  if (!mayCallHubTools(caller)) {
    await recordMcpDenial(deps.mcpAcl, caller, name, "call", "scope");
    return jsonRpcToolResult(id, `missing required scope: ${MCP_CALL_SCOPE}`, true);
  }
  const split = splitHubWireToolName(name);
  if (!split) return jsonRpcError(id, -32601, `unknown tool '${name}'`);

  const auth = await authorizeWithHub(caller, split.providerId, split.toolId, deps, {
    isBusTool: false,
    retryOnLocalRestart: true,
  });
  if (auth.status === "unavailable") {
    return jsonRpcError(id, auth.timeout ? -32005 : -32004, auth.message);
  }
  if (auth.status === "deny") {
    await recordMcpDenial(deps.mcpAcl, caller, name, "call", "acl", null);
    return jsonRpcToolResult(id, `not allowed to call ${name}`, true);
  }
  if (!deps.mcpHub) return jsonRpcError(id, -32004, "MCP hub is not configured or not running");

  // The Gateway reaches the hub without an MCP session, so the hub would derive the
  // idempotency key from (caller session, "stateless", JSON-RPC id) and two clients of one
  // Principal reusing id 1 would collide. Supply a unique key unless the client sent one.
  const meta = objectParam(record._meta);
  const idempotencyKey = typeof meta.idempotencyKey === "string" && meta.idempotencyKey
    ? meta.idempotencyKey
    : `gateway:${randomUUID()}`;
  try {
    const body = await deps.mcpHub.callTool(caller, id, {
      name,
      arguments: objectParam(record.arguments),
      _meta: { ...meta, idempotencyKey },
    });
    return { status: 200, body };
  } catch (err) {
    if (err instanceof McpHubUnavailableError) {
      return jsonRpcError(id, err.reason === "timeout" ? -32005 : -32004, err.message);
    }
    return jsonRpcError(id, -32603, "MCP hub tool call failed");
  }
}

async function toolCall(
  id: unknown,
  params: unknown,
  caller: GatewayCallerIdentity,
  deps: ApiDeps,
): Promise<ApiResponse> {
  const record = objectParam(params);
  const name = stringField(record.name);
  if (!name) return jsonRpcError(id, -32602, "missing 'name' in tools/call params");

  const tool = TOOLS.find((candidate) => candidate.name === name);
  if (!tool) {
    if (isHubToolName(name)) return hubToolCall(id, name, record, caller, deps);
    return jsonRpcError(id, -32601, `unknown tool '${name}'`);
  }
  if (!allowed(caller, tool)) {
    await recordMcpDenial(deps.mcpAcl, caller, `nexus_bus__${tool.name}`, "call", "scope");
    return jsonRpcToolResult(id, `missing required scope: ${tool.scope}`, true);
  }

  const meta = objectParam(record._meta);
  const forwardProof = typeof meta.hubForwardProof === "string" && meta.hubForwardProof.trim()
    ? meta.hubForwardProof.trim()
    : undefined;
  const auth = await authorizeWithHub(caller, BUILTIN_BUS_PROVIDER_ID, tool.name, deps, {
    forwardProof,
    isBusTool: true,
    retryOnLocalRestart: true,
  });
  if (auth.status === "unavailable") {
    return jsonRpcError(id, auth.timeout ? -32005 : -32004, auth.message);
  }
  if (auth.status === "deny") {
    await recordMcpDenial(deps.mcpAcl, caller, `nexus_bus__${tool.name}`, "call", "acl", null);
    return jsonRpcToolResult(id, `not allowed to call ${tool.name}`, true);
  }

  const args = objectParam(record.arguments);
  try {
    const result = await executeTool(tool.name, args, caller, deps);
    return jsonRpcToolResult(id, JSON.stringify(result, null, 2), false);
  } catch (err) {
    const message = err instanceof Error ? err.message : "tool call failed";
    return jsonRpcToolResult(id, message, true);
  }
}

async function executeTool(
  name: string,
  args: Record<string, unknown>,
  caller: GatewayCallerIdentity,
  deps: ApiDeps,
): Promise<unknown> {
  switch (name) {
    case "dm":
      return sendMessage(
        {
          to: { verb: "dm", name: requiredString(args, "to") },
          body: requiredMessage(args, "message"),
          summary: stringField(args.summary),
        },
        caller,
        deps,
      );
    case "post":
      return sendMessage(
        {
          to: { verb: "post", thread: requiredString(args, "thread") },
          body: requiredMessage(args, "message"),
          summary: stringField(args.summary),
        },
        caller,
        deps,
      );
    case "reply":
      return sendMessage(
        {
          to: { verb: "reply" },
          body: requiredMessage(args, "message"),
          summary: stringField(args.summary),
        },
        caller,
        deps,
      );
    case "publish":
      return sendMessage(
        {
          to: { verb: "publish", topic: requiredString(args, "topic") },
          body: requiredMessage(args, "message"),
          summary: stringField(args.summary),
        },
        caller,
        deps,
      );
    default:
      throw new Error(`tool '${name}' is listed but not implemented by network MCP yet`);
  }
}

async function sendMessage(
  req: SendRequest,
  caller: GatewayCallerIdentity,
  deps: ApiDeps,
): Promise<Ack> {
  assertSendRequestBody(req);
  const ack = deps.messagePost
    ? await deps.messagePost.send(req, caller)
    : deps.commands
      ? await deps.commands.submit<Ack>(COMMAND_KINDS.messagePostSend, req, caller)
      : null;
  if (!ack) throw new Error("command ingress is not configured");
  return { messageId: ack.messageId };
}

function allowed(caller: GatewayCallerIdentity, tool: McpTool): boolean {
  return principalMeetsTier(caller, tool.tier ?? Tier.Agent) && principalHasScope(caller, tool.scope);
}

function rpcRequest(value: unknown): JsonRpcRequest {
  return value && typeof value === "object" ? (value as JsonRpcRequest) : {};
}

function objectParam(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : {};
}

function stringField(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

function requiredString(args: Record<string, unknown>, key: string): string {
  const value = stringField(args[key]);
  if (!value) throw new Error(`missing required argument '${key}'`);
  return value;
}

function requiredMessage(args: Record<string, unknown>, key: string): string {
  const value = stringField(args[key]);
  if (value === undefined) throw new Error(`missing required argument '${key}'`);
  return value;
}

function jsonRpcResult(id: unknown, result: unknown): ApiResponse {
  return { status: 200, body: { jsonrpc: "2.0", id: id ?? null, result } };
}

function jsonRpcToolResult(id: unknown, text: string, isError: boolean): ApiResponse {
  return jsonRpcResult(id, { content: [{ type: "text", text }], isError });
}

function jsonRpcError(id: unknown, code: number, message: string): ApiResponse {
  return { status: 200, body: { jsonrpc: "2.0", id: id ?? null, error: { code, message } } };
}
