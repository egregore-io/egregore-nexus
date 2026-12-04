import { randomUUID } from "node:crypto";
import type {
  ApiDeps,
  ApiResponse,
  GatewayCallerIdentity,
  PrincipalScope,
} from "@server/api/http";
import { fail } from "@server/api/http";
import { MCP_CALL_SCOPE, principalHasMcpScope, principalHasScope, principalMeetsTier } from "@server/auth/principal";
import { COMMAND_KINDS } from "@server/command/ingress";
import { assertSendRequestBody } from "@server/messagePost/validate";
import { Tier, type Ack, type SendRequest } from "@shared/types";
import { McpHubUnavailableError, type McpWireTool } from "./hubClient";
import { loadMcpAccess, recordMcpDenial, type McpAccess } from "./acl";

interface JsonRpcRequest {
  jsonrpc?: string;
  id?: unknown;
  method?: string;
  params?: unknown;
}

interface McpTool {
  name: string;
  description: string;
  inputSchema: Record<string, unknown>;
  scope: PrincipalScope;
  tier?: Tier;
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

/** Network MCP JSON-RPC endpoint over the gateway Principal spine. */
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
      const localTools = visibleTools(caller).map(({ scope: _scope, tier: _tier, ...tool }) => tool);
      return jsonRpcResult(req.id, {
        tools: deps.mcpHub ? [...localTools, ...(await hubTools(caller, deps))] : localTools,
      });
    }
    case "tools/call":
      return toolCall(req.id, req.params, caller, deps);
    default:
      return jsonRpcError(req.id, -32601, `method not found: '${req.method}'`);
  }
}

function visibleTools(caller: GatewayCallerIdentity): McpTool[] {
  return TOOLS.filter((tool) => allowed(caller, tool));
}

/**
 * Hub tools are namespaced `<provider>__<tool>`. The hub's own bus provider (bare names and
 * `nexus_bus__*` aliases) is left out: bus tools here are the Gateway's own, served locally.
 */
export function isHubToolName(name: string): boolean {
  return name.includes("__") && !name.startsWith("nexus_bus__") && !TOOLS.some((t) => t.name === name);
}

/** Credential cap for hub tools: `mcp:call` at Agent tier. The ACL decides per tool. */
function mayCallHubTools(caller: GatewayCallerIdentity): boolean {
  return principalHasMcpScope(caller, MCP_CALL_SCOPE);
}

/**
 * Hub tools visible to `caller`: those the ACL lets it `list`. An absent or unreachable hub,
 * or an unreadable ACL (fail closed), contributes none.
 */
async function hubTools(caller: GatewayCallerIdentity, deps: ApiDeps): Promise<McpWireTool[]> {
  if (!deps.mcpHub || !mayCallHubTools(caller)) return [];
  let access: McpAccess;
  try {
    access = await loadMcpAccess(deps, caller);
  } catch {
    return [];
  }
  try {
    return (await deps.mcpHub.listTools(caller)).filter((tool) =>
      isHubToolName(tool.name) && access.allows("list", { type: "tool", name: tool.name }));
  } catch {
    return [];
  }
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
  // The ACL decides before any hub contact or hub token minting; an unreadable ACL refuses.
  let access: McpAccess;
  try {
    access = await loadMcpAccess(deps, caller);
  } catch {
    return jsonRpcError(id, -32004, "MCP access control list is unavailable");
  }
  const decision = access.decide("call", { type: "tool", name });
  if (decision.decision !== "allow") {
    await recordMcpDenial(deps.mcpAcl, caller, name, "call", "acl", decision.decidedBy);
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
    return jsonRpcToolResult(id, `missing required scope: ${tool.scope}`, true);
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

function jsonRpcError(id: unknown, code: number, message: string): ApiResponse {
  return {
    status: 200,
    body: { jsonrpc: "2.0", id: id ?? null, error: { code, message } },
  };
}

function jsonRpcToolResult(id: unknown, text: string, isError: boolean): ApiResponse {
  return jsonRpcResult(id, {
    content: [{ type: "text", text }],
    isError,
  });
}
