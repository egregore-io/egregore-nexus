// In-process fake of the nexus-mcp-hub control + /mcp surface, served through a `fetch` stub.
// Mirrors the statuses of core/crates/nexus-mcp-hub/src/http.rs closely enough for Gateway
// proxy tests: admin-only register/providers/tokens, provider-token-or-admin provider routes
// (401 unknown provider, 403 wrong token), poll 200/204, DELETE 204, /mcp 401 on bad token.
export const FAKE_ADMIN_TOKEN = "fake-admin-secret-0123456789";

interface FakeProvider {
  id: string;
  token: string;
  registrationId: string;
  online: boolean;
  tools: Array<{ id: string; description?: string }>;
  queue: Array<Record<string, unknown>>;
  results: Map<string, unknown>;
}

export interface FakeHubCall {
  method: string;
  path: string;
  bearer: string | undefined;
  body: unknown;
}

export interface FakeHubGrantRule {
  agentId: string;
  target: string; // "*", "<provider>", or "<provider>/<tool>"
  effect: "allow" | "deny";
}

export interface FakeHubForwardProof {
  proof: string;
  tool: string;
  caller: {
    agentId: string;
    sessionId: string;
    name: string;
    project: string;
  };
}

export class FakeMcpHub {
  readonly baseUrl = "http://127.0.0.1:4102";
  readonly calls: FakeHubCall[] = [];
  readonly ipcCalls: Array<{ method: string; params: Record<string, unknown> }> = [];
  readonly issued: Array<{ token: string; identity: Record<string, unknown> }> = [];
  readonly tokens = new Map<string, Record<string, unknown>>();
  readonly providers = new Map<string, FakeProvider>();
  /** Extra bare/aliased tools the hub's built-in bus would list. */
  busTools = ["dm", "post", "inbox"];
  /** In-memory Hub grant rules evaluated by `ipcCall("grants.check" / "grants.verify_forward")`. */
  grantRules: FakeHubGrantRule[] = [];
  /** Globally disabled providers or `<provider>/<tool>` targets. */
  disabledGlobal = new Set<string>();
  /** Single-use forward proofs consumed by `grants.verify_forward`. */
  forwardProofs = new Map<string, FakeHubForwardProof>();
  /** Default local grant policy (`"allow_local"` or `"deny_all"`). */
  defaultLocalPolicy: "allow_local" | "deny_all" = "allow_local";
  down = false;
  /** Optional transient failure counter for `ipcCall` (simulates Hub restart recovery). */
  ipcFailuresRemaining = 0;
  /** When set, a poll waits on this promise before answering (to test the Gateway leg budget). */
  pollGate: ((signal: AbortSignal | undefined) => Promise<void>) | undefined;
  private seq = 0;

  endpoint() {
    return { baseUrl: this.baseUrl, adminToken: FAKE_ADMIN_TOKEN };
  }

  /** Evaluate Hub deny-wins-everywhere grant rules for `ipcCall`. */
  private evaluateGrant(
    agentId: string,
    providerId: string,
    toolId: string,
    origin: string,
  ): { allowed: boolean; reason: string } {
    if (this.disabledGlobal.has(providerId)) {
      return { allowed: false, reason: "global_provider_disabled" };
    }
    if (toolId !== "*" && this.disabledGlobal.has(`${providerId}/${toolId}`)) {
      return { allowed: false, reason: "global_tool_disabled" };
    }
    const matchesTarget = (target: string) =>
      target === "*"
      || target === providerId
      || (toolId !== "*" && target === `${providerId}/${toolId}`);
    const agentRules = this.grantRules.filter((r) => r.agentId === agentId && matchesTarget(r.target));
    if (agentRules.some((r) => r.effect === "deny")) {
      return { allowed: false, reason: "explicit_deny" };
    }
    if (agentRules.some((r) => r.effect === "allow")) {
      return { allowed: true, reason: "explicit_allow" };
    }
    if (origin === "remote") {
      return { allowed: false, reason: "remote_default_deny" };
    }
    if (this.defaultLocalPolicy === "deny_all") {
      return { allowed: false, reason: "default_deny_all" };
    }
    return { allowed: true, reason: "default_allow_local" };
  }

  readonly ipcCall = async (
    method: string,
    params: Record<string, unknown>,
  ): Promise<Record<string, unknown>> => {
    this.ipcCalls.push({ method, params });
    if (this.down || this.ipcFailuresRemaining > 0) {
      if (this.ipcFailuresRemaining > 0) this.ipcFailuresRemaining--;
      const { McpHubUnavailableError } = await import("../hubClient");
      throw new McpHubUnavailableError("unreachable", "fake MCP hub IPC socket unreachable");
    }
    if (method === "grants.check") {
      const agentId = String(params.agentId ?? "");
      const providerId = String(params.providerId ?? "");
      const toolId = String(params.toolId ?? "");
      const origin = String(params.origin ?? "local");
      const decision = this.evaluateGrant(agentId, providerId, toolId, origin);
      return { allowed: decision.allowed, reason: decision.reason, revision: 1 };
    }
    if (method === "grants.verify_forward") {
      const proof = String(params.proof ?? "");
      const tool = String(params.tool ?? "");
      const rec = this.forwardProofs.get(proof);
      if (!rec || rec.tool !== tool) {
        return { valid: false, allowed: false, reason: "invalid_or_expired_proof" };
      }
      this.forwardProofs.delete(proof);
      const decision = this.evaluateGrant(rec.caller.agentId, "nexus_bus", tool, "local");
      return {
        valid: true,
        allowed: decision.allowed,
        reason: decision.reason,
        caller: rec.caller,
      };
    }
    throw new Error(`unsupported fake hub IPC method: ${method}`);
  };

  /** Simulate a hub restart that forgets issued caller tokens. */
  revokeAllCallerTokens() {
    this.tokens.clear();
  }

  /** Simulate the hub forgetting dynamic providers (restart). */
  forgetProviders() {
    this.providers.clear();
  }

  enqueue(providerId: string, payload: Record<string, unknown>) {
    this.providers.get(providerId)!.queue.push(payload);
  }

  readonly fetch = async (input: string | URL | Request, init?: RequestInit): Promise<Response> => {
    if (this.down) throw new TypeError("fetch failed: ECONNREFUSED");
    const url = new URL(typeof input === "string" ? input : input instanceof URL ? input.href : input.url);
    const method = (init?.method ?? "GET").toUpperCase();
    const headers = new Headers(init?.headers);
    const bearer = /^Bearer (.+)$/.exec(headers.get("authorization") ?? "")?.[1];
    const body = typeof init?.body === "string" && init.body ? JSON.parse(init.body) : undefined;
    this.calls.push({ method, path: url.pathname + url.search, bearer, body });
    const isAdmin = bearer === FAKE_ADMIN_TOKEN;
    const path = url.pathname;

    if (path === "/tokens/issue" && method === "POST") {
      if (!isAdmin) return json({ error: "invalid admin bearer token" }, 403);
      const token = `nxmcp_${(++this.seq).toString(16).padStart(8, "0")}`;
      this.tokens.set(token, body);
      this.issued.push({ token, identity: body });
      return json({ token, caller: body, hubUrl: `${this.baseUrl}/mcp`, brokerMode: "live", ready: true });
    }
    if (path === "/providers" && method === "GET") {
      if (!isAdmin) return json({ error: "invalid admin bearer token" }, 403);
      return json({
        providers: [...this.providers.values()].map((p) => ({
          id: p.id, displayName: p.id, kind: "dynamic", online: p.online, toolCount: p.tools.length,
        })),
      });
    }
    if (path === "/providers/register" && method === "POST") {
      if (!isAdmin) return json({ error: "invalid admin bearer token" }, 403);
      if (body?.invoke?.transport !== "pull") return json({ error: "fake hub expects pull" }, 400);
      const id = String(body.providerId);
      const provider: FakeProvider = {
        id,
        token: `nxprov_${(++this.seq).toString(16).padStart(8, "0")}`,
        registrationId: `reg_${this.seq}`,
        online: true,
        tools: Array.isArray(body.tools) ? body.tools : [],
        queue: [],
        results: new Map(),
      };
      this.providers.set(id, provider);
      return json({
        providerId: id,
        registrationId: provider.registrationId,
        providerToken: provider.token,
        leaseExpiresAtMs: 1_000_000,
        toolCount: provider.tools.length,
      });
    }

    const providerMatch = /^\/providers\/([^/]+)(\/.*)?$/.exec(path);
    if (providerMatch) {
      const id = decodeURIComponent(providerMatch[1]!);
      const rest = providerMatch[2] ?? "";
      const provider = this.providers.get(id);
      if (!provider) {
        return isAdmin
          ? json({ error: `dynamic provider '${id}' not found` }, 404)
          : json({ error: "invalid provider bearer token" }, 401);
      }
      if (!isAdmin && bearer !== provider.token) {
        return json({ error: "invalid provider or admin bearer token" }, 403);
      }
      if (rest === "" && method === "DELETE") {
        this.providers.delete(id);
        return new Response(null, { status: 204 });
      }
      if (rest === "/heartbeat" && method === "POST") {
        if (!provider.online) return json({ error: `provider offline: ${id}` }, 410);
        return json({ providerId: id, registrationId: provider.registrationId, leaseExpiresAtMs: 2_000_000 });
      }
      if (rest === "/catalog" && method === "PUT") {
        provider.tools = body.tools;
        return json({ ok: true, providerId: id, registrationId: provider.registrationId, toolCount: provider.tools.length });
      }
      if (rest === "/invocations/poll" && method === "POST") {
        if (this.pollGate) await this.pollGate(init?.signal ?? undefined);
        const next = provider.queue.shift();
        return next ? json(next) : new Response(null, { status: 204 });
      }
      const resultMatch = /^\/invocations\/([^/]+)\/result$/.exec(rest);
      if (resultMatch && method === "POST") {
        const requestId = decodeURIComponent(resultMatch[1]!);
        if (requestId === "req_unknown") {
          return json({ error: `unknown or expired invocation '${requestId}'` }, 404);
        }
        provider.results.set(requestId, body);
        return json({ ok: true, requestId });
      }
    }

    if (path === "/mcp" && method === "POST") {
      const caller = bearer ? this.tokens.get(bearer) : undefined;
      if (!caller) return json({ error: "invalid or revoked hub bearer token" }, 401);
      const id = body?.id ?? null;
      if (body?.method === "tools/list") {
        const tools = [
          ...this.busTools.map((name) => ({ name, description: "hub bus", inputSchema: { type: "object" } })),
          { name: "nexus_bus__dm", description: "alias", inputSchema: { type: "object" } },
          ...[...this.providers.values()].filter((p) => p.online).flatMap((p) =>
            p.tools.map((t) => ({
              name: `${p.id}__${t.id}`,
              description: t.description ?? t.id,
              inputSchema: { type: "object" },
            }))),
        ];
        return json({ jsonrpc: "2.0", id, result: { tools } });
      }
      if (body?.method === "tools/call") {
        const name = String(body.params?.name ?? "");
        if (name.endsWith("__fail")) {
          return json({ jsonrpc: "2.0", id, error: { code: -32602, message: "invalid arguments: bad input" } });
        }
        if (name.endsWith("__leak")) {
          return json({ jsonrpc: "2.0", id, error: { code: -32000, message: `upstream said ${bearer}` } });
        }
        return json({
          jsonrpc: "2.0",
          id,
          result: {
            content: [{ type: "text", text: JSON.stringify({ tool: name, args: body.params?.arguments, caller }) }],
            isError: false,
          },
        });
      }
      return json({ jsonrpc: "2.0", id, error: { code: -32601, message: "unsupported" } });
    }
    return json({ error: "no route" }, 404);
  };
}

function json(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });
}
