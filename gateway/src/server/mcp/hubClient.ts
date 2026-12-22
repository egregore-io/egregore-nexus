// Gateway-side client for the per-machine MCP hub (core/crates/nexus-mcp-hub).
//
// The SDK talks only to the Gateway. This module lets Gateway routes:
//   • proxy the hub's dynamic provider registry (`/providers/...`) on behalf of the calling
//     Principal, keeping each provider bound to the Principal that registered it; and
//   • list/call hub tools over the hub's `POST /mcp` as the calling Principal.
//
// Secrets held here and NEVER returned to clients or logged:
//   • the hub admin token (from discovery, used for /providers/register, /providers, /tokens/issue);
//   • per-Principal hub tokens (`nxmcp_…`, minted via /tokens/issue, cached in memory);
//   • per-provider tokens (`nxprov_…`, returned by register, kept server-side and stripped
//     from the register response).
// Hub error messages are passed through with any of those values redacted.
import { randomUUID } from "node:crypto";
import { createConnection } from "node:net";
import type { ApiResponse, GatewayCallerIdentity } from "@server/api/http";
import { fail, ok } from "@server/api/http";
import { Kind, Locality } from "@shared/types";
import { isLocalOperator } from "./acl";
import { isPrivilegedAgent } from "@server/permissions/authorize";
import {
  createMcpHubDiscovery,
  type McpHubEndpoint,
  type McpHubEndpointResolver,
} from "./hubDiscovery";

/** Hub provider id grammar (`validate_provider_id` in nexus-mcp-hub types.rs). */
export const PROVIDER_ID_PATTERN = /^[a-z][a-z0-9_]{0,31}$/;
/** Hub invocation ids are `req_<uuid>`; accept a conservative superset. */
const REQUEST_ID_PATTERN = /^[A-Za-z0-9_.:-]{1,128}$/;

/** Ordinary control calls (register/heartbeat/catalog/delete/result/tokens). */
export const MCP_HUB_CONTROL_TIMEOUT_MS = 10_000;
/** Hub long-poll waits at most 30 s (`MAX_POLL_WAIT_MS`); the Gateway leg allows 35 s. */
export const MCP_HUB_POLL_TIMEOUT_MS = 35_000;
/** Hub caps one tool call at 60 s (`MAX_TOOL_TIMEOUT_MS`); the Gateway leg allows 65 s. */
export const MCP_HUB_TOOL_CALL_TIMEOUT_MS = 65_000;
const MAX_CONTROL_RESPONSE_BYTES = 4 * 1024 * 1024;
const MAX_MCP_RESPONSE_BYTES = 8 * 1024 * 1024;

export type McpHubFailure = "not_configured" | "unreachable" | "timeout" | "bad_response" | "admin_rejected";

/** The hub could not be used (absent, down, slow, or rejected the Gateway's admin credential). */
export class McpHubUnavailableError extends Error {
  constructor(readonly reason: McpHubFailure, message: string) {
    super(message);
    this.name = "McpHubUnavailableError";
  }
}

/** One tool in MCP `tools/list` wire shape. */
export interface McpWireTool {
  name: string;
  description?: string;
  inputSchema?: unknown;
  [key: string]: unknown;
}

/** Built-in Nexus bus read tools forwarded from the MCP Hub to Gateway REST. */
export type HubBusReadTool = "history" | "read" | "search";

/** Built-in Nexus bus tools authorized via Hub `grants.verify_forward`. */
export type HubForwardedBusTool = HubBusReadTool | "dm" | "post" | "reply" | "publish";

/** Verified caller identity returned by Hub `grants.verify_forward` over `hub.sock`. */
export interface HubForwardVerifiedCaller {
  agentId: string;
  sessionId: string;
  name: string;
  project: string;
  role?: string;
  origin?: string;
  senderKind?: string;
  tier?: string;
  clientKey?: string;
}

/** Result of Hub `grants.verify_forward` over `hub.sock`. */
export interface HubForwardGrantVerification {
  valid: boolean;
  allowed: boolean;
  wouldDeny?: boolean;
  reason?: string;
  caller?: HubForwardVerifiedCaller;
}

/** Result of Hub `grants.check` over `hub.sock`. */
export interface HubCallerGrantCheck {
  allowed: boolean;
  wouldDeny?: boolean;
  reason?: string;
  revision?: number;
}

export interface McpHubClient {
  registerProvider(caller: GatewayCallerIdentity, body: unknown): Promise<ApiResponse>;
  heartbeat(caller: GatewayCallerIdentity, providerId: string, body: unknown): Promise<ApiResponse>;
  updateCatalog(caller: GatewayCallerIdentity, providerId: string, body: unknown): Promise<ApiResponse>;
  unregister(
    caller: GatewayCallerIdentity,
    providerId: string,
    query: Record<string, string | undefined>,
  ): Promise<ApiResponse>;
  poll(
    caller: GatewayCallerIdentity,
    providerId: string,
    body: unknown,
    query: Record<string, string | undefined>,
  ): Promise<ApiResponse>;
  submitResult(
    caller: GatewayCallerIdentity,
    providerId: string,
    requestId: string,
    body: unknown,
  ): Promise<ApiResponse>;
  /** Hub tools visible to `caller` (throws `McpHubUnavailableError`). */
  listTools(caller: GatewayCallerIdentity): Promise<McpWireTool[]>;
  /** Forward one `tools/call` as `caller`; returns the hub's JSON-RPC response body. */
  callTool(caller: GatewayCallerIdentity, id: unknown, params: Record<string, unknown>): Promise<unknown>;
  /** Verify a single-use Hub forwarding proof and live grant for a Gateway-owned bus tool. */
  verifyForwardGrant(proof: string, tool: HubForwardedBusTool): Promise<HubForwardGrantVerification>;
  /** Check whether an agent holds a live Hub grant for `(providerId, toolId)`. */
  checkToolGrant(
    agentId: string,
    providerId: string,
    toolId: string,
    origin?: "local" | "remote",
  ): Promise<HubCallerGrantCheck>;
}

export interface McpHubClientOptions {
  resolveEndpoint: McpHubEndpointResolver;
  fetch?: typeof fetch;
  /** Optional IPC call seam for unit tests; production uses UDS `hub.sock`. */
  ipcCall?: (method: string, params: Record<string, unknown>) => Promise<Record<string, unknown>>;
}

interface ProviderBinding {
  ownerKey: string;
  baseUrl: string;
  registrationId: string;
  providerToken: string;
}

interface HubResult {
  status: number;
  json: unknown;
}

interface HubTokenRequest {
  agentId: string;
  sessionId: string;
  incarnationId: string;
  name: string;
  project: string;
  role: string;
}

/**
 * Stable owner identity for provider bindings: the agent or person, not one token.
 * Locality and principalId keep a local and a remote Principal with the same name apart.
 */
export function principalOwnerKey(caller: GatewayCallerIdentity): string {
  return JSON.stringify([
    caller.kind ?? "", caller.locality ?? "", caller.principalId ?? "",
    caller.project, caller.name, caller.agentId ?? "",
  ]);
}

/** Hub caller origin ("local" | "remote") derived strictly from Principal locality. */
export function hubOriginFor(caller: GatewayCallerIdentity): "local" | "remote" {
  return (caller.locality ?? Locality.Local) === Locality.Local ? "local" : "remote";
}

/** Hub caller identity minted for a Gateway Principal (the hub's `VerifiedCaller`). */
export function hubIdentityFor(caller: GatewayCallerIdentity): HubTokenRequest {
  const kind = caller.kind ?? Kind.Agent;
  return {
    // Agents carry a stable a_* id; anyone else is keyed so local and remote never collide.
    agentId: caller.agentId
      ?? (caller.principalId ? `${kind}:${caller.principalId}` : `${kind}:${caller.locality ?? "local"}:${caller.project}:${caller.name}`),
    sessionId: caller.sessionId ?? caller.runtimeId ?? "gateway",
    incarnationId: "gateway",
    name: caller.name,
    project: caller.project,
    role: kind === Kind.Agent ? "agent" : kind,
  };
}

/**
 * Acting on ANOTHER principal's provider id (taking over a live id, or heartbeat, catalog,
 * delete, poll and result on it) is for a local human operator only, the same notion as ACL
 * edits and role writes (T-924). An Admin-tier caller with the provide right manages only
 * its own provider.
 */
function mayActOnOthersProviders(caller: GatewayCallerIdentity): boolean {
  // T-1296: a privileged agent has the operator's authority over other providers.
  return isLocalOperator(caller) || isPrivilegedAgent(caller);
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return Boolean(value) && typeof value === "object" && !Array.isArray(value);
}

function noContent(): ApiResponse {
  return { status: 204, body: null };
}

export function createMcpHubClient(options: McpHubClientOptions): McpHubClient {
  const doFetch = options.fetch ?? fetch;
  const bindings = new Map<string, ProviderBinding>();
  const hubTokens = new Map<string, Promise<string>>();
  const registerLocks = new Map<string, Promise<unknown>>();
  const knownSecrets = new Set<string>();

  function redact(text: string): string {
    let out = text;
    for (const secret of knownSecrets) {
      if (secret) out = out.split(secret).join("[redacted]");
    }
    return out.replace(/\b(nxmcp|nxprov|nxgr)_[A-Za-z0-9]+/g, "[redacted]");
  }

  async function requireEndpoint(): Promise<McpHubEndpoint> {
    let endpoint: McpHubEndpoint | null;
    try {
      endpoint = await options.resolveEndpoint();
    } catch {
      endpoint = null;
    }
    if (!endpoint) throw new McpHubUnavailableError("not_configured", "MCP hub is not configured or not running");
    knownSecrets.add(endpoint.adminToken);
    return endpoint;
  }

  async function hubFetch(
    endpoint: McpHubEndpoint,
    req: {
      method: string;
      path: string;
      bearer: string;
      body?: unknown;
      timeoutMs?: number;
      maxBytes?: number;
    },
  ): Promise<HubResult> {
    const controller = new AbortController();
    const timeoutMs = req.timeoutMs ?? MCP_HUB_CONTROL_TIMEOUT_MS;
    const timer = setTimeout(() => controller.abort(), timeoutMs);
    try {
      let res: Response;
      try {
        res = await doFetch(`${endpoint.baseUrl}${req.path}`, {
          method: req.method,
          redirect: "manual",
          signal: controller.signal,
          headers: {
            authorization: `Bearer ${req.bearer}`,
            accept: "application/json",
            ...(req.body !== undefined ? { "content-type": "application/json" } : {}),
          },
          ...(req.body !== undefined ? { body: JSON.stringify(req.body) } : {}),
        });
      } catch {
        if (controller.signal.aborted) {
          throw new McpHubUnavailableError("timeout", `MCP hub did not answer within ${timeoutMs} ms`);
        }
        throw new McpHubUnavailableError("unreachable", "MCP hub is unreachable");
      }
      if (res.status >= 300 && res.status < 400) {
        await res.body?.cancel().catch(() => {});
        throw new McpHubUnavailableError("bad_response", "MCP hub answered with an unexpected redirect");
      }
      const text = await readCapped(res, req.maxBytes ?? MAX_CONTROL_RESPONSE_BYTES, controller, timeoutMs);
      let json: unknown;
      if (text) {
        try {
          json = JSON.parse(text);
        } catch {
          json = undefined;
        }
      }
      return { status: res.status, json };
    } finally {
      clearTimeout(timer);
    }
  }

  async function readCapped(
    res: Response,
    maxBytes: number,
    controller: AbortController,
    timeoutMs: number,
  ): Promise<string> {
    if (!res.body) return "";
    const reader = res.body.getReader();
    const chunks: Uint8Array[] = [];
    let total = 0;
    try {
      for (;;) {
        const { done, value } = await reader.read();
        if (done) break;
        if (!value) continue;
        total += value.byteLength;
        if (total > maxBytes) {
          await reader.cancel().catch(() => {});
          throw new McpHubUnavailableError("bad_response", "MCP hub response exceeded the size limit");
        }
        chunks.push(value);
      }
    } catch (err) {
      if (err instanceof McpHubUnavailableError) throw err;
      if (controller.signal.aborted) {
        throw new McpHubUnavailableError("timeout", `MCP hub did not answer within ${timeoutMs} ms`);
      }
      throw new McpHubUnavailableError("unreachable", "MCP hub connection failed");
    }
    return new TextDecoder().decode(concat(chunks, total));
  }

  function hubErrorMessage(result: HubResult): string {
    const raw = isRecord(result.json) && typeof result.json.error === "string"
      ? result.json.error
      : `MCP hub returned HTTP ${result.status}`;
    return redact(raw);
  }

  /** Map a non-success hub control response to a Gateway error response. */
  function hubFailure(result: HubResult): ApiResponse {
    const message = hubErrorMessage(result);
    if (result.status === 410) return fail(410, message, "provider_offline");
    if (result.status >= 500) return fail(502, message, "mcp_hub_error");
    if (result.status >= 400) return fail(result.status, message);
    return fail(502, message, "mcp_hub_error");
  }

  function adminRejected(): never {
    throw new McpHubUnavailableError("admin_rejected", "MCP hub rejected the Gateway's admin credential");
  }

  // ── per-Principal hub tokens ────────────────────────────────────────────────
  function hubTokenKey(endpoint: McpHubEndpoint, identity: HubTokenRequest): string {
    return JSON.stringify([endpoint.baseUrl, identity.agentId, identity.sessionId, identity.name, identity.project, identity.role]);
  }

  async function hubIpcCall(
    ipcSocket: string,
    method: string,
    params: unknown,
    timeoutMs: number,
  ): Promise<Record<string, unknown>> {
    return new Promise((resolvePromise, rejectPromise) => {
      const id = `gw-${randomUUID()}`;
      const sock = createConnection(ipcSocket);
      let settled = false;
      let buf = "";
      const finish = (err: Error | null, value?: Record<string, unknown>) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        sock.destroy();
        if (err) rejectPromise(err);
        else resolvePromise(value!);
      };
      const timer = setTimeout(() => {
        finish(new McpHubUnavailableError("timeout", `MCP hub IPC ${method} timed out`));
      }, timeoutMs);
      sock.on("connect", () => {
        sock.write(`${JSON.stringify({ id, method, params })}\n`);
      });
      sock.on("data", (chunk) => {
        buf += chunk.toString("utf8");
        if (buf.length > MAX_CONTROL_RESPONSE_BYTES) {
          finish(new McpHubUnavailableError("bad_response", "MCP hub IPC response exceeded limit"));
          return;
        }
        const nl = buf.indexOf("\n");
        if (nl === -1) return;
        const line = buf.slice(0, nl).trim();
        let parsed: unknown;
        try {
          parsed = JSON.parse(line);
        } catch {
          finish(new McpHubUnavailableError("bad_response", "malformed JSON from MCP hub IPC"));
          return;
        }
        if (!isRecord(parsed) || parsed.id !== id) {
          finish(new McpHubUnavailableError("bad_response", "mismatched MCP hub IPC reply id"));
          return;
        }
        if (parsed.ok !== true || !isRecord(parsed.result)) {
          finish(new McpHubUnavailableError("bad_response", "MCP hub IPC request failed"));
          return;
        }
        finish(null, parsed.result);
      });
      sock.on("error", () => {
        finish(new McpHubUnavailableError("unreachable", "MCP hub IPC socket unreachable"));
      });
      sock.on("end", () => {
        finish(new McpHubUnavailableError("bad_response", "MCP hub IPC closed before replying"));
      });
    });
  }

  function hubToken(endpoint: McpHubEndpoint, caller: GatewayCallerIdentity): Promise<string> {
    const identity = hubIdentityFor(caller);
    const key = hubTokenKey(endpoint, identity);
    const cached = hubTokens.get(key);
    if (cached) return cached;
    const minted = (async () => {
      if (endpoint.ipcSocket) {
        const res = await hubIpcCall(
          endpoint.ipcSocket,
          "tokens.issue",
          identity,
          MCP_HUB_CONTROL_TIMEOUT_MS,
        );
        const token = typeof res.token === "string" ? res.token : "";
        if (!token) {
          throw new McpHubUnavailableError("bad_response", "MCP hub did not issue a caller token");
        }
        knownSecrets.add(token);
        return token;
      }
      const result = await hubFetch(endpoint, {
        method: "POST",
        path: "/tokens/issue",
        bearer: endpoint.adminToken,
        body: identity,
      });
      if (result.status === 401 || result.status === 403) adminRejected();
      const token = isRecord(result.json) ? result.json.token : undefined;
      if (result.status !== 200 || typeof token !== "string" || !token) {
        throw new McpHubUnavailableError("bad_response", "MCP hub did not issue a caller token");
      }
      knownSecrets.add(token);
      return token;
    })();
    hubTokens.set(key, minted);
    minted.catch(() => {
      if (hubTokens.get(key) === minted) hubTokens.delete(key);
    });
    return minted;
  }

  function dropHubToken(endpoint: McpHubEndpoint, caller: GatewayCallerIdentity, token: Promise<string>) {
    const key = hubTokenKey(endpoint, hubIdentityFor(caller));
    if (hubTokens.get(key) === token) hubTokens.delete(key);
  }

  /** POST one JSON-RPC message to the hub's `/mcp` as `caller`; re-mints once on hub 401. */
  async function mcpRpc(
    caller: GatewayCallerIdentity,
    rpc: Record<string, unknown>,
    timeoutMs: number,
  ): Promise<unknown> {
    const endpoint = await requireEndpoint();
    for (let attempt = 0; attempt < 2; attempt++) {
      const tokenPromise = hubToken(endpoint, caller);
      const token = await tokenPromise;
      const result = await hubFetch(endpoint, {
        method: "POST",
        path: "/mcp",
        bearer: token,
        body: rpc,
        timeoutMs,
        maxBytes: MAX_MCP_RESPONSE_BYTES,
      });
      if (result.status === 401) {
        dropHubToken(endpoint, caller, tokenPromise);
        continue;
      }
      if (isRecord(result.json) && (isRecord(result.json.error) || "result" in result.json)) {
        return result.json;
      }
      throw new McpHubUnavailableError("bad_response", `MCP hub returned HTTP ${result.status} without a JSON-RPC body`);
    }
    throw new McpHubUnavailableError("bad_response", "MCP hub rejected a freshly issued caller token");
  }

  // ── provider registry ───────────────────────────────────────────────────────
  async function withRegisterLock<T>(providerId: string, fn: () => Promise<T>): Promise<T> {
    const prev = registerLocks.get(providerId) ?? Promise.resolve();
    const run = prev.catch(() => {}).then(fn);
    registerLocks.set(providerId, run);
    try {
      return await run;
    } finally {
      if (registerLocks.get(providerId) === run) registerLocks.delete(providerId);
    }
  }

  async function hubProviderState(endpoint: McpHubEndpoint, providerId: string): Promise<"online" | "offline" | "absent"> {
    const result = await hubFetch(endpoint, { method: "GET", path: "/providers", bearer: endpoint.adminToken });
    if (result.status === 401 || result.status === 403) adminRejected();
    const providers = isRecord(result.json) && Array.isArray(result.json.providers) ? result.json.providers : null;
    if (result.status !== 200 || !providers) {
      throw new McpHubUnavailableError("bad_response", "MCP hub provider list was unreadable");
    }
    const entry = providers.find((p) => isRecord(p) && p.id === providerId);
    if (!isRecord(entry)) return "absent";
    return entry.online === false ? "offline" : "online";
  }

  async function registerProvider(caller: GatewayCallerIdentity, body: unknown): Promise<ApiResponse> {
    if (!isRecord(body)) return fail(400, "invalid request body: expected a JSON object");
    const providerId = body.providerId;
    if (typeof providerId !== "string" || !PROVIDER_ID_PATTERN.test(providerId)) {
      return fail(400, "invalid request body: providerId must match ^[a-z][a-z0-9_]{0,31}$");
    }
    if (body.invoke !== undefined && !(isRecord(body.invoke) && body.invoke.transport === "pull")) {
      return fail(400, "invalid request body: only the 'pull' invoke transport is available through the Gateway");
    }
    const ownerKey = principalOwnerKey(caller);
    return withRegisterLock(providerId, async () => {
      const endpoint = await requireEndpoint();
      const existing = bindings.get(providerId);
      const ownedByCaller = existing?.ownerKey === ownerKey;
      if (!ownedByCaller && !mayActOnOthersProviders(caller)) {
        // The hub's register REPLACES a live dynamic provider with the same id, so a
        // non-owner may only take an id that is not live on the hub.
        if (await hubProviderState(endpoint, providerId) === "online") {
          return fail(409, `provider id '${providerId}' is registered by another principal`, "provider_conflict");
        }
      }
      const result = await hubFetch(endpoint, {
        method: "POST",
        path: "/providers/register",
        bearer: endpoint.adminToken,
        body: { ...body, invoke: { transport: "pull" } },
      });
      if (result.status === 401 || result.status === 403) adminRejected();
      if (result.status !== 200) return hubFailure(result);
      if (!isRecord(result.json)) {
        throw new McpHubUnavailableError("bad_response", "MCP hub register response was unreadable");
      }
      const { providerToken, ...publicBody } = result.json;
      const registrationId = publicBody.registrationId;
      if (typeof providerToken !== "string" || !providerToken || typeof registrationId !== "string") {
        throw new McpHubUnavailableError("bad_response", "MCP hub register response was incomplete");
      }
      knownSecrets.add(providerToken);
      bindings.set(providerId, { ownerKey, baseUrl: endpoint.baseUrl, registrationId, providerToken });
      return ok(publicBody);
    });
  }

  type BoundCall = (endpoint: McpHubEndpoint, binding: ProviderBinding) => Promise<HubResult>;

  async function providerCall(
    caller: GatewayCallerIdentity,
    providerId: string,
    call: BoundCall,
    onSuccess: (result: HubResult, binding: ProviderBinding) => ApiResponse,
  ): Promise<ApiResponse> {
    if (!PROVIDER_ID_PATTERN.test(providerId)) {
      return fail(400, "provider id must match ^[a-z][a-z0-9_]{0,31}$");
    }
    const binding = bindings.get(providerId);
    if (!binding) return fail(404, `provider '${providerId}' is not registered through this Gateway`);
    if (binding.ownerKey !== principalOwnerKey(caller) && !mayActOnOthersProviders(caller)) {
      return fail(403, `provider '${providerId}' belongs to another principal`);
    }
    const endpoint = await requireEndpoint();
    const result = await call(endpoint, binding);
    if (result.status === 401 || result.status === 403) {
      // The hub no longer knows this registration (hub restart or replaced registration).
      if (bindings.get(providerId) === binding) bindings.delete(providerId);
      return fail(410, "provider registration is no longer active on the MCP hub; register again", "provider_gone");
    }
    if (result.status >= 200 && result.status < 300) return onSuccess(result, binding);
    return hubFailure(result);
  }

  const providerPath = (providerId: string) => `/providers/${encodeURIComponent(providerId)}`;
  const jsonOk = (result: HubResult) => ok(result.json ?? {});

  return {
    registerProvider,

    heartbeat: (caller, providerId, body) =>
      providerCall(caller, providerId, (endpoint, binding) => hubFetch(endpoint, {
        method: "POST",
        path: `${providerPath(providerId)}/heartbeat`,
        bearer: binding.providerToken,
        body: isRecord(body) ? body : {},
      }), jsonOk),

    updateCatalog: (caller, providerId, body) => {
      if (!isRecord(body)) return Promise.resolve(fail(400, "invalid request body: expected a JSON object"));
      return providerCall(caller, providerId, (endpoint, binding) => hubFetch(endpoint, {
        method: "PUT",
        path: `${providerPath(providerId)}/catalog`,
        bearer: binding.providerToken,
        body,
      }), jsonOk);
    },

    unregister: (caller, providerId, query) =>
      providerCall(caller, providerId, (endpoint, binding) => {
        const qs = query.registrationId ? `?registrationId=${encodeURIComponent(query.registrationId)}` : "";
        return hubFetch(endpoint, {
          method: "DELETE",
          path: `${providerPath(providerId)}${qs}`,
          bearer: binding.providerToken,
        });
      }, (_result, binding) => {
        if (bindings.get(providerId) === binding) bindings.delete(providerId);
        return noContent();
      }),

    poll: (caller, providerId, body, query) =>
      providerCall(caller, providerId, (endpoint, binding) => {
        const params = new URLSearchParams();
        if (query.registrationId) params.set("registrationId", query.registrationId);
        if (query.waitMs && /^[0-9]{1,9}$/.test(query.waitMs)) params.set("waitMs", query.waitMs);
        const encoded = params.toString();
        const qs = encoded ? `?${encoded}` : "";
        return hubFetch(endpoint, {
          method: "POST",
          path: `${providerPath(providerId)}/invocations/poll${qs}`,
          bearer: binding.providerToken,
          body: isRecord(body) ? body : {},
          timeoutMs: MCP_HUB_POLL_TIMEOUT_MS,
        });
      }, (result) => (result.status === 204 ? noContent() : jsonOk(result))),

    submitResult: (caller, providerId, requestId, body) => {
      if (!REQUEST_ID_PATTERN.test(requestId)) return Promise.resolve(fail(400, "invalid invocation request id"));
      if (!isRecord(body)) return Promise.resolve(fail(400, "invalid request body: expected a JSON object"));
      return providerCall(caller, providerId, (endpoint, binding) => hubFetch(endpoint, {
        method: "POST",
        path: `${providerPath(providerId)}/invocations/${encodeURIComponent(requestId)}/result`,
        bearer: binding.providerToken,
        body,
      }), jsonOk);
    },

    async listTools(caller) {
      const body = await mcpRpc(caller, { jsonrpc: "2.0", id: 1, method: "tools/list", params: {} }, MCP_HUB_CONTROL_TIMEOUT_MS);
      const result = isRecord(body) ? body.result : undefined;
      const tools = isRecord(result) && Array.isArray(result.tools) ? result.tools : [];
      return tools.filter((t): t is McpWireTool => isRecord(t) && typeof t.name === "string");
    },

    async callTool(caller, id, params) {
      const body = await mcpRpc(
        caller,
        { jsonrpc: "2.0", id: id ?? null, method: "tools/call", params },
        MCP_HUB_TOOL_CALL_TIMEOUT_MS,
      );
      if (!isRecord(body)) return body;
      const out: Record<string, unknown> = { ...body, id: id ?? null };
      if (isRecord(out.error) && typeof out.error.message === "string") {
        out.error = { ...out.error, message: redact(out.error.message) };
      }
      return out;
    },

    async verifyForwardGrant(proof, tool) {
      let res: Record<string, unknown>;
      if (options.ipcCall) {
        res = await options.ipcCall("grants.verify_forward", { proof, tool });
      } else {
        const endpoint = await requireEndpoint();
        if (!endpoint.ipcSocket) {
          throw new McpHubUnavailableError("not_configured", "MCP hub IPC socket is not configured");
        }
        res = await hubIpcCall(
          endpoint.ipcSocket,
          "grants.verify_forward",
          { proof, tool },
          MCP_HUB_CONTROL_TIMEOUT_MS,
        );
      }
      const valid = res.valid === true;
      const allowed = res.allowed === true;
      const wouldDeny = res.wouldDeny === true;
      const reason = typeof res.reason === "string" ? res.reason : undefined;
      const rawCaller = isRecord(res.caller) ? res.caller : undefined;
      let caller: HubForwardVerifiedCaller | undefined;
      if (
        rawCaller &&
        typeof rawCaller.agentId === "string" &&
        typeof rawCaller.sessionId === "string" &&
        typeof rawCaller.name === "string" &&
        typeof rawCaller.project === "string"
      ) {
        caller = {
          agentId: rawCaller.agentId,
          sessionId: rawCaller.sessionId,
          name: rawCaller.name,
          project: rawCaller.project,
          ...(typeof rawCaller.role === "string" ? { role: rawCaller.role } : {}),
          ...(typeof rawCaller.origin === "string" ? { origin: rawCaller.origin } : {}),
          ...(typeof rawCaller.senderKind === "string" ? { senderKind: rawCaller.senderKind } : {}),
          ...(typeof rawCaller.tier === "string" ? { tier: rawCaller.tier } : {}),
          ...(typeof rawCaller.clientKey === "string" ? { clientKey: rawCaller.clientKey } : {}),
        };
      }
      return { valid, allowed, wouldDeny, reason, caller };
    },

    async checkToolGrant(agentId, providerId, toolId, origin = "local") {
      let res: Record<string, unknown>;
      if (options.ipcCall) {
        res = await options.ipcCall("grants.check", { agentId, providerId, toolId, origin });
      } else {
        const endpoint = await requireEndpoint();
        if (!endpoint.ipcSocket) {
          throw new McpHubUnavailableError("not_configured", "MCP hub IPC socket is not configured");
        }
        res = await hubIpcCall(
          endpoint.ipcSocket,
          "grants.check",
          { agentId, providerId, toolId, origin },
          MCP_HUB_CONTROL_TIMEOUT_MS,
        );
      }
      return {
        allowed: res.allowed === true,
        ...(res.wouldDeny === true ? { wouldDeny: true } : {}),
        ...(typeof res.reason === "string" ? { reason: res.reason } : {}),
        ...(typeof res.revision === "number" ? { revision: res.revision } : {}),
      };
    },
  };
}

function concat(chunks: Uint8Array[], total: number): Uint8Array {
  const out = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    out.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return out;
}

/** Map an unavailable hub to the Gateway's 503/504 error shape. */
export function mcpHubUnavailableResponse(err: McpHubUnavailableError): ApiResponse {
  if (err.reason === "timeout") return fail(504, err.message, "mcp_hub_timeout");
  return fail(503, err.message, "mcp_hub_unavailable");
}

let sharedClient: McpHubClient | undefined;

/** Process-wide client over the hub discovery seam (env override → `$NEXUS_HOME/mcp-hub/hub.json`). */
export function gatewayMcpHub(): McpHubClient {
  sharedClient ??= createMcpHubClient({ resolveEndpoint: createMcpHubDiscovery() });
  return sharedClient;
}
