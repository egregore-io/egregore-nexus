/**
 * Provider-agnostic Gateway HTTP handlers for `/api/v1/accounts*` and
 * `/api/v1/identities/:agentId/accounts*` (T-1310 §9.3).
 *
 * Security invariants:
 * - Reads require T-1234 `authorize()` (`accounts:read` or human `admin:*`), rejecting agents.
 * - Mutations strictly require human local operator (`admin:*` AND `isHumanOperator` AND
 *   `!isPrivilegedAgent`), explicitly denying `privileged` agents (`Tier::Admin`).
 */
import { z } from "zod";
import { Kind } from "@shared/types";
import {
  GatewayError,
  ValidationError,
  ok,
  type Handler,
  type HandlerCtx,
} from "./http";
import { authorize, isHumanOperator, isPrivilegedAgent } from "@server/permissions/authorize";
import { principalHasScope } from "@server/auth/principal";
import { isOwnerPasskeyCaller } from "@server/devices/auth";
import {
  createPluginAccountsProvider,
  type AccountsProviderPort,
  type IdentityAttachResult,
  type RemovalAgentView,
  type RemovalErrorAgent,
} from "@server/accounts/provider";
import {
  discoverRegisteredLoginHarnesses,
  getDefaultAccountLoginManager,
  validateProxyUrl,
  type AccountLoginManager,
} from "@server/accounts/loginManager";
import {
  getDefaultOpenCodeKeyManager,
  type OpenCodeKeyManager,
} from "@server/accounts/opencodeKeys";
import {
  enrichAccountsWithObservedQuota,
  normalizeAccountHarness,
} from "@server/accounts/quotaMerge";
import { emitGatewayLog } from "@server/logging/nexusLogsDb";
import { gatewayChangeBus } from "@server/store/changeBus";

function publishAccountsChanged(): void {
  gatewayChangeBus.publish("account-roster");
}

const SafeIdSchema = z
  .string()
  .trim()
  .min(1)
  .max(128)
  .regex(
    /^[A-Za-z0-9][A-Za-z0-9_-]*$/,
    "must start with an ASCII alphanumeric character and contain only ASCII alphanumeric, '_', or '-'",
  );

const HarnessSchema = z.enum(["claude", "codex", "antigravity", "agy", "opencode", "hermes"]);

const RenameLabelBodySchema = z.object({
  label: z
    .string()
    .trim()
    .min(1, "label must be 1..=64 characters")
    .max(64, "label must be 1..=64 characters"),
});

const AttachAccountBodySchema = z.union([
  z.object({
    accountId: SafeIdSchema,
    replace: z.boolean().optional().default(false),
  }),
  z.object({
    own: z.literal(true),
    harness: HarnessSchema.optional(),
    replace: z.boolean().optional().default(false),
  }),
]);

const RemoveAccountBodySchema = z.object({
  revision: z.string().trim().min(1, "revision is required").max(256),
});

const LoginIdSchema = z
  .string()
  .trim()
  .min(1)
  .max(128)
  .regex(/^login_[A-Za-z0-9_-]{8,64}$/, "invalid loginId");

const StartLoginBodySchema = z.object({
  harness: HarnessSchema,
  label: z
    .string()
    .trim()
    .min(1, "label must be 1..=64 characters")
    .max(64, "label must be 1..=64 characters")
    .optional(),
  accountId: SafeIdSchema.optional(),
  proxyUrl: z.string().max(512).nullable().optional(),
  preferDeviceCode: z.boolean().optional(),
});

const SetProxyBodySchema = z.object({
  proxyUrl: z.string().max(512).nullable(),
});

const CheckOpenCodeKeyBodySchema = z.object({
  providerId: z.string().trim().min(1).max(64),
  apiKey: z.string().min(1).max(4096),
});

const SaveOpenCodeKeyBodySchema = z.object({
  apiKey: z.string().min(1).max(4096),
});

const RemoveOpenCodeKeyBodySchema = z
  .object({
    credentialId: z.string().trim().min(1).max(128).optional(),
    includeOAuth: z.boolean().optional(),
  })
  .optional();

function getLoginManager(ctx: HandlerCtx): AccountLoginManager {
  return ctx.deps.accountLoginManager ?? getDefaultAccountLoginManager();
}

function getOpenCodeKeyManager(ctx: HandlerCtx): OpenCodeKeyManager {
  return ctx.deps.openCodeKeyManager ?? getDefaultOpenCodeKeyManager();
}

function normalizeOptionalProxyBody(raw: string | null): string | null {
  if (raw === null) return null;
  const trimmed = raw.trim();
  if (!trimmed) return null;
  return validateProxyUrl(trimmed);
}

function getProvider(ctx: HandlerCtx): AccountsProviderPort {
  return ctx.deps.accountsProvider ?? createPluginAccountsProvider();
}

function requireAccountsRead(ctx: HandlerCtx): void {
  const caller = ctx.req.caller;
  if (!caller) {
    throw new GatewayError(401, "authentication required");
  }
  if (isPrivilegedAgent(caller) || caller.kind === Kind.Agent || caller.agentId !== undefined) {
    throw new GatewayError(403, "agent callers cannot enumerate accounts");
  }
  const decision = authorize(caller, "admin");
  if (decision.allow) return;
  if (
    (caller.kind === Kind.Human || isOwnerPasskeyCaller(caller)) &&
    principalHasScope(caller, "accounts:read")
  ) {
    return;
  }
  throw new GatewayError(403, decision.message);
}

/**
 * Strictly human local operator gate (`admin:*` + `isHumanOperator` + `!isPrivilegedAgent`).
 * Explicitly rejects `privileged` agents (`Tier::Admin` + `isPrivilegedAgent === true`),
 * standard agents, system identities, and device principals.
 */
function requireHumanOperatorMutation(ctx: HandlerCtx): void {
  const caller = ctx.req.caller;
  if (!caller) {
    throw new GatewayError(401, "authentication required");
  }
  if (isPrivilegedAgent(caller) || caller.kind !== Kind.Human || caller.agentId !== undefined) {
    throw new GatewayError(
      403,
      "account and attachment mutations require human local operator authority (agents including privileged agents are denied)",
    );
  }
  if (caller.devicePrincipal) {
    throw new GatewayError(403, "device principals cannot mutate accounts or attachments");
  }
  const decision = authorize(caller, "mcp.policy");
  if (!decision.allow) {
    throw new GatewayError(403, decision.message);
  }
  if (!isHumanOperator(caller)) {
    throw new GatewayError(403, "requires human operator authority");
  }
}

function parseParam(raw: string | undefined, schema: z.ZodType<string>, name: string): string {
  const res = schema.safeParse(raw);
  if (!res.success) {
    throw new ValidationError(`invalid ${name}: ${res.error.issues[0]?.message ?? "invalid"}`);
  }
  return res.data;
}

export const listAccounts: Handler = async (ctx) => {
  requireAccountsRead(ctx);
  const provider = getProvider(ctx);
  const result = await provider.listAccounts();
  // Account removal stays disabled on Windows until junction/hard-link-safe cleanup is verified.
  const canRemove = process.platform === "win32" ? false : Boolean(result.canRemove);
  if (result.accounts.length > 0 && ctx.deps.canonicalDb) {
    const accounts = await enrichAccountsWithObservedQuota(result.accounts, {
      canonicalDb: ctx.deps.canonicalDb,
      provider,
    });
    return ok({ ...result, accounts, canRemove });
  }
  return ok({ ...result, canRemove });
};

function isRunningStatus(raw: unknown): boolean {
  if (typeof raw !== "string") return false;
  const normalized = raw.trim().toLowerCase();
  return normalized.length > 0 && normalized !== "stopped" && normalized !== "offline";
}

async function enrichRemovalAgents(
  ctx: HandlerCtx,
  agents: RemovalAgentView[],
): Promise<RemovalAgentView[]> {
  if (agents.length === 0 || !ctx.deps.canonicalDb) return agents;
  const needsLookup = agents.some((a) => !a.name || a.name === a.agentId || !a.running);
  if (!needsLookup) return agents;

  let db;
  try {
    db = await ctx.deps.canonicalDb();
  } catch {
    return agents;
  }

  const ids = [...new Set(agents.map((a) => a.agentId))];
  const placeholders = ids.map(() => "?").join(", ");
  const namesById = new Map<string, string>();
  const runningById = new Map<string, boolean>();

  for (const sql of [
    `SELECT agent_id, name FROM identities_directory_v1 WHERE agent_id IN (${placeholders})`,
    `SELECT agent_id, name FROM agents WHERE agent_id IN (${placeholders})`,
  ]) {
    try {
      const rs = await db.execute({ sql, args: ids });
      for (const row of rs.rows) {
        const agentId = typeof row.agent_id === "string" ? row.agent_id : "";
        const name = typeof row.name === "string" ? row.name.trim() : "";
        if (agentId && name && !namesById.has(agentId)) {
          namesById.set(agentId, name);
        }
      }
    } catch {
      // Optional table/view may be absent in this store layout.
    }
  }

  try {
    const rs = await db.execute({
      sql: `SELECT agent_id, status FROM core_shared_runtime_status_v1 WHERE agent_id IN (${placeholders})`,
      args: ids,
    });
    for (const row of rs.rows) {
      const agentId = typeof row.agent_id === "string" ? row.agent_id : "";
      if (!agentId) continue;
      if (isRunningStatus(row.status)) {
        runningById.set(agentId, true);
      } else if (!runningById.has(agentId)) {
        runningById.set(agentId, false);
      }
    }
  } catch {
    // Optional view may be absent in minimal test setups.
  }

  return agents.map((agent) => {
    const resolvedName =
      !agent.name || agent.name === agent.agentId ? namesById.get(agent.agentId) : undefined;
    const resolvedRunning = runningById.get(agent.agentId);
    return {
      agentId: agent.agentId,
      name: resolvedName ?? agent.name,
      running: agent.running || resolvedRunning === true,
    };
  });
}

async function enrichRemovalErrorAgents(
  ctx: HandlerCtx,
  agents: RemovalErrorAgent[],
): Promise<RemovalErrorAgent[]> {
  if (agents.length === 0 || !ctx.deps.canonicalDb) return agents;
  const enriched = await enrichRemovalAgents(
    ctx,
    agents.map((a) => ({ agentId: a.agentId, name: a.name, running: a.running ?? false })),
  );
  return agents.map((orig, idx) => {
    const resolved = enriched[idx]!;
    return orig.running === undefined
      ? { agentId: resolved.agentId, name: resolved.name }
      : { agentId: resolved.agentId, name: resolved.name, running: resolved.running };
  });
}

async function inferAgentHarness(
  provider: AccountsProviderPort,
  ctx: HandlerCtx,
  agentId: string,
): Promise<string | null> {
  try {
    const listed = await provider.listAccounts();
    const harnesses = new Set<string>();
    for (const acc of listed.accounts) {
      if (acc.attachedIdentities.some((i) => i.agentId === agentId)) {
        harnesses.add(normalizeAccountHarness(acc.harness));
      }
    }
    if (harnesses.size === 1) {
      return [...harnesses][0]!;
    }
  } catch {
    // Best-effort lookup from attached accounts.
  }

  if (ctx.deps.canonicalDb) {
    try {
      const db = await ctx.deps.canonicalDb();
      const harnesses = new Set<string>();
      for (const sql of [
        "SELECT DISTINCT harness FROM core_shared_runtime_status_v1 WHERE agent_id = ? AND harness IS NOT NULL AND harness != ''",
        "SELECT default_harness AS harness FROM agents WHERE agent_id = ? AND default_harness IS NOT NULL AND default_harness != ''",
      ]) {
        try {
          const rs = await db.execute({ sql, args: [agentId] });
          for (const row of rs.rows) {
            const raw = typeof row.harness === "string" ? row.harness : "";
            const normalized = normalizeAccountHarness(raw);
            if (normalized) harnesses.add(normalized);
          }
        } catch {
          // Optional table/view may be absent in this store layout.
        }
      }
      if (harnesses.size === 1) {
        return [...harnesses][0]!;
      }
    } catch {
      // Best-effort lookup from canonical DB.
    }
  }

  return null;
}

export const getAccountRemoval: Handler = async (ctx) => {
  requireAccountsRead(ctx);
  if (process.platform === "win32") {
    throw new GatewayError(503, "account removal is disabled on Windows");
  }
  const id = parseParam(ctx.params.id, SafeIdSchema, "account id");
  const provider = getProvider(ctx);
  if (!provider.getAccountRemoval) {
    throw new GatewayError(503, "installed accounts provider does not support account removal");
  }
  const signingIn = getLoginManager(ctx).isSigningIn(id);
  const plan = await provider.getAccountRemoval(id, { signingIn });
  const agents = await enrichRemovalAgents(ctx, plan.agents);
  return ok({ ...plan, agents });
};

export const removeAccount: Handler = async (ctx) => {
  requireHumanOperatorMutation(ctx);
  if (process.platform === "win32") {
    throw new GatewayError(503, "account removal is disabled on Windows");
  }
  const startedAt = Date.now();
  const id = parseParam(ctx.params.id, SafeIdSchema, "account id");
  const body = RemoveAccountBodySchema.safeParse(ctx.req.body);
  if (!body.success) {
    throw new ValidationError(body.error.issues[0]?.message ?? "invalid remove request");
  }
  const provider = getProvider(ctx);
  if (!provider.removeAccount) {
    throw new GatewayError(503, "installed accounts provider does not support account removal");
  }
  const signingIn = getLoginManager(ctx).isSigningIn(id);
  try {
    const result = await provider.removeAccount(id, body.data.revision, { signingIn });
    emitGatewayLog({
      level: "info",
      component: "gateway",
      event: "account.remove",
      summary: `removed account ${id}`,
      outcome: "ok",
      duration_ms: Date.now() - startedAt,
      data: {
        account_id: id,
        folder_removed: result.folderRemoved,
      },
    });
    publishAccountsChanged();
    return ok(result);
  } catch (err) {
    emitGatewayLog({
      level: "error",
      component: "gateway",
      event: "account.remove",
      summary: `failed to remove account ${id}`,
      outcome: "fail",
      duration_ms: Date.now() - startedAt,
      error: {
        kind: err instanceof Error ? err.name : "Error",
        message: err instanceof Error ? err.message : String(err),
      },
      data: {
        account_id: id,
      },
    });
    if (
      err instanceof GatewayError &&
      err.code === 409 &&
      err.details &&
      typeof err.details === "object" &&
      !Array.isArray(err.details)
    ) {
      const details = err.details as { errorCode?: string; agents?: RemovalErrorAgent[] };
      if (
        (details.errorCode === "agents_attached" || details.errorCode === "agents_running") &&
        Array.isArray(details.agents)
      ) {
        const enrichedAgents = await enrichRemovalErrorAgents(ctx, details.agents);
        throw new GatewayError(err.code, err.message, {
          ...details,
          agents: enrichedAgents,
        });
      }
    }
    throw err;
  }
};

function isUnsupportedOwnLoginMethod(err: unknown): boolean {
  return (
    err instanceof GatewayError &&
    err.code === 400 &&
    /unsupported accountsV1 method/i.test(err.message)
  );
}

export const getAccount: Handler = async (ctx) => {
  requireAccountsRead(ctx);
  const id = parseParam(ctx.params.id, SafeIdSchema, "account id");
  const provider = getProvider(ctx);
  const account = await provider.getAccount(id);
  if (ctx.deps.canonicalDb) {
    const [enriched] = await enrichAccountsWithObservedQuota([account], {
      canonicalDb: ctx.deps.canonicalDb,
      provider,
    });
    return ok({ account: enriched ?? account });
  }
  return ok({ account });
};

export const renameAccountLabel: Handler = async (ctx) => {
  requireHumanOperatorMutation(ctx);
  const id = parseParam(ctx.params.id, SafeIdSchema, "account id");
  const body = RenameLabelBodySchema.safeParse(ctx.req.body);
  if (!body.success) {
    throw new ValidationError(body.error.issues[0]?.message ?? "invalid label");
  }
  const account = await getProvider(ctx).renameAccount(id, body.data.label);
  publishAccountsChanged();
  return ok({ account });
};

export const pauseAccount: Handler = async (ctx) => {
  requireHumanOperatorMutation(ctx);
  const id = parseParam(ctx.params.id, SafeIdSchema, "account id");
  const account = await getProvider(ctx).pauseAccount(id);
  publishAccountsChanged();
  return ok({ account });
};

export const resumeAccount: Handler = async (ctx) => {
  requireHumanOperatorMutation(ctx);
  const id = parseParam(ctx.params.id, SafeIdSchema, "account id");
  const account = await getProvider(ctx).resumeAccount(id);
  publishAccountsChanged();
  return ok({ account });
};

export const refreshAccountUsage: Handler = async (ctx) => {
  requireHumanOperatorMutation(ctx);
  const id = parseParam(ctx.params.id, SafeIdSchema, "account id");
  const account = await getProvider(ctx).refreshUsage(id);
  publishAccountsChanged();
  return ok({ account });
};

export const attachIdentityAccount: Handler = async (ctx) => {
  requireHumanOperatorMutation(ctx);
  const startedAt = Date.now();
  const agentId = parseParam(ctx.params.agentId, SafeIdSchema, "agentId");
  const body = AttachAccountBodySchema.safeParse(ctx.req.body);
  if (!body.success) {
    throw new ValidationError(body.error.issues[0]?.message ?? "invalid attach request");
  }
  const provider = getProvider(ctx);
  if ("own" in body.data) {
    const harness = body.data.harness
      ? normalizeAccountHarness(body.data.harness)
      : await inferAgentHarness(provider, ctx, agentId);
    if (!harness) {
      throw new ValidationError("harness is required when selecting this computer's own login");
    }
    try {
      let attachments: IdentityAttachResult;
      try {
        attachments = await provider.detachIdentityAccount(agentId, harness);
      } catch (err) {
        if (
          err instanceof GatewayError &&
          (err.code === 404 || /not attached|no attachment/i.test(err.message))
        ) {
          attachments = { agentId, byHarness: {}, version: 0 };
        } else {
          throw err;
        }
      }
      if (provider.setIdentityOwnLogin) {
        try {
          await provider.setIdentityOwnLogin(agentId, harness, true);
        } catch (err) {
          if (isUnsupportedOwnLoginMethod(err)) {
            throw new GatewayError(
              503,
              "installed accounts provider does not support selecting this computer's own login",
            );
          }
          throw err;
        }
      }
      emitGatewayLog({
        level: "info",
        component: "gateway",
        event: "account.own_login",
        summary: `selected host login for ${harness} on ${agentId}`,
        outcome: "ok",
        agent: agentId,
        duration_ms: Date.now() - startedAt,
        data: {
          agent_id: agentId,
          harness,
          own: true,
        },
      });
      publishAccountsChanged();
      return ok({ attachments, own: true, harness });
    } catch (err) {
      emitGatewayLog({
        level: "error",
        component: "gateway",
        event: "account.own_login",
        summary: `failed to select host login for ${harness} on ${agentId}`,
        outcome: "fail",
        agent: agentId,
        duration_ms: Date.now() - startedAt,
        error: {
          kind: err instanceof Error ? err.name : "Error",
          message: err instanceof Error ? err.message : String(err),
        },
        data: {
          agent_id: agentId,
          harness,
          own: true,
        },
      });
      throw err;
    }
  }
  const eventName = body.data.replace ? "account.switch" : "account.attach";
  const requestedAccountId = body.data.accountId;
  try {
    const attachments = await provider.attachIdentityAccount(
      agentId,
      requestedAccountId,
      body.data.replace,
    );
    if (provider.setIdentityOwnLogin) {
      const matchedEntry = Object.entries(attachments.byHarness).find(
        ([, accId]) => accId === requestedAccountId,
      );
      const matchedHarness = matchedEntry ? normalizeAccountHarness(matchedEntry[0]) : null;
      if (matchedHarness) {
        try {
          await provider.setIdentityOwnLogin(agentId, matchedHarness, false);
        } catch (err) {
          if (!isUnsupportedOwnLoginMethod(err)) {
            throw err;
          }
        }
      }
    }
    emitGatewayLog({
      level: "info",
      component: "gateway",
      event: eventName,
      summary: `${body.data.replace ? "switched" : "attached"} account ${body.data.accountId} on ${agentId}`,
      outcome: "ok",
      agent: agentId,
      duration_ms: Date.now() - startedAt,
      data: {
        agent_id: agentId,
        account_id: body.data.accountId,
        replace: Boolean(body.data.replace),
        attachment_count: Object.keys(attachments.byHarness).length,
      },
    });
    publishAccountsChanged();
    return ok({ attachments });
  } catch (err) {
    emitGatewayLog({
      level: "error",
      component: "gateway",
      event: eventName,
      summary: `failed to ${body.data.replace ? "switch" : "attach"} account ${body.data.accountId} on ${agentId}`,
      outcome: "fail",
      agent: agentId,
      duration_ms: Date.now() - startedAt,
      error: {
        kind: err instanceof Error ? err.name : "Error",
        message: err instanceof Error ? err.message : String(err),
      },
      data: {
        agent_id: agentId,
        account_id: body.data.accountId,
        replace: Boolean(body.data.replace),
      },
    });
    throw err;
  }
};

export const detachIdentityAccount: Handler = async (ctx) => {
  requireHumanOperatorMutation(ctx);
  const startedAt = Date.now();
  const agentId = parseParam(ctx.params.agentId, SafeIdSchema, "agentId");
  const harness = parseParam(ctx.params.harness, HarnessSchema, "harness");
  const canonicalHarness = normalizeAccountHarness(harness);
  const provider = getProvider(ctx);
  try {
    const attachments = await provider.detachIdentityAccount(agentId, harness);
    if (provider.setIdentityOwnLogin) {
      try {
        await provider.setIdentityOwnLogin(agentId, canonicalHarness, true);
      } catch (err) {
        if (!isUnsupportedOwnLoginMethod(err)) {
          throw err;
        }
      }
    }
    emitGatewayLog({
      level: "info",
      component: "gateway",
      event: "account.detach",
      summary: `detached ${canonicalHarness} account from ${agentId}`,
      outcome: "ok",
      agent: agentId,
      duration_ms: Date.now() - startedAt,
      data: {
        agent_id: agentId,
        harness: canonicalHarness,
        attachment_count: Object.keys(attachments.byHarness).length,
      },
    });
    publishAccountsChanged();
    return ok({ attachments });
  } catch (err) {
    emitGatewayLog({
      level: "error",
      component: "gateway",
      event: "account.detach",
      summary: `failed to detach ${canonicalHarness} account from ${agentId}`,
      outcome: "fail",
      agent: agentId,
      duration_ms: Date.now() - startedAt,
      error: {
        kind: err instanceof Error ? err.name : "Error",
        message: err instanceof Error ? err.message : String(err),
      },
      data: {
        agent_id: agentId,
        harness: canonicalHarness,
      },
    });
    throw err;
  }
};

export const listLoginHarnesses: Handler = async (ctx) => {
  requireAccountsRead(ctx);
  const harnesses = await discoverRegisteredLoginHarnesses({
    provider: getProvider(ctx),
    canonicalDb: ctx.deps.canonicalDb,
    env: ctx.deps.loginHarnessEnv,
  });
  return ok({ harnesses });
};

export const startAccountLogin: Handler = async (ctx) => {
  requireHumanOperatorMutation(ctx);
  const body = StartLoginBodySchema.safeParse(ctx.req.body);
  if (!body.success) {
    throw new ValidationError(body.error.issues[0]?.message ?? "invalid login start request");
  }
  const result = await getLoginManager(ctx).start(getProvider(ctx), {
    harness: body.data.harness,
    label: body.data.label,
    accountId: body.data.accountId,
    proxyUrl: body.data.proxyUrl,
    preferDeviceCode: body.data.preferDeviceCode,
  });
  return ok(result);
};

export const getAccountLoginStatus: Handler = async (ctx) => {
  requireHumanOperatorMutation(ctx);
  const loginId = parseParam(ctx.params.loginId, LoginIdSchema, "loginId");
  const status = await getLoginManager(ctx).getStatus(loginId);
  return ok(status);
};

export const cancelAccountLogin: Handler = async (ctx) => {
  requireHumanOperatorMutation(ctx);
  const loginId = parseParam(ctx.params.loginId, LoginIdSchema, "loginId");
  const status = await getLoginManager(ctx).cancel(loginId);
  publishAccountsChanged();
  return ok(status);
};

export const setAccountProxy: Handler = async (ctx) => {
  requireHumanOperatorMutation(ctx);
  const id = parseParam(ctx.params.id, SafeIdSchema, "account id");
  const body = SetProxyBodySchema.safeParse(ctx.req.body);
  if (!body.success) {
    throw new ValidationError(body.error.issues[0]?.message ?? "invalid proxyUrl");
  }
  const cleanProxy = normalizeOptionalProxyBody(body.data.proxyUrl);
  const provider = getProvider(ctx);
  if (!provider.setAccountProxy) {
    throw new GatewayError(503, "installed accounts provider does not support proxy settings");
  }
  const account = await provider.setAccountProxy(id, cleanProxy);
  publishAccountsChanged();
  return ok({ account });
};

async function resolveInheritedProxyForAgent(
  provider: AccountsProviderPort,
  agentId: string,
): Promise<{ proxyUrl: string | null; accountId: string | null }> {
  try {
    const listed = await provider.listAccounts();
    for (const acc of listed.accounts) {
      if (
        acc.status !== "archived" &&
        acc.proxyUrl &&
        acc.attachedIdentities.some((i) => i.agentId === agentId)
      ) {
        return { proxyUrl: acc.proxyUrl, accountId: acc.id };
      }
    }
  } catch {
    // Best-effort inheritance lookup.
  }
  return { proxyUrl: null, accountId: null };
}

export const getIdentityProxy: Handler = async (ctx) => {
  requireAccountsRead(ctx);
  const agentId = parseParam(ctx.params.agentId, SafeIdSchema, "agentId");
  let proxyUrl: string | null = null;
  if (ctx.deps.daemonQuery) {
    const raw = (await ctx.deps.daemonQuery(
      "agent_proxy.get",
      { agentId },
      ctx.req.caller,
    )) as { proxyUrl?: string | null } | undefined;
    proxyUrl = raw?.proxyUrl ?? null;
  }
  const inherited = await resolveInheritedProxyForAgent(getProvider(ctx), agentId);
  const effectiveProxyUrl = proxyUrl ?? inherited.proxyUrl;
  return ok({
    agentId,
    proxyUrl,
    effectiveProxyUrl,
    inheritedFromAccountId: proxyUrl ? null : inherited.accountId,
  });
};

export const setIdentityProxy: Handler = async (ctx) => {
  requireHumanOperatorMutation(ctx);
  const agentId = parseParam(ctx.params.agentId, SafeIdSchema, "agentId");
  const body = SetProxyBodySchema.safeParse(ctx.req.body);
  if (!body.success) {
    throw new ValidationError(body.error.issues[0]?.message ?? "invalid proxyUrl");
  }
  const cleanProxy = normalizeOptionalProxyBody(body.data.proxyUrl);
  if (!ctx.deps.daemonQuery) {
    throw new GatewayError(503, "daemon IPC is unavailable for agent proxy settings");
  }
  const raw = (await ctx.deps.daemonQuery(
    "agent_proxy.set",
    { agentId, proxyUrl: cleanProxy },
    ctx.req.caller,
  )) as { proxyUrl?: string | null } | undefined;
  const savedProxy = raw?.proxyUrl ?? cleanProxy;
  const inherited = await resolveInheritedProxyForAgent(getProvider(ctx), agentId);
  const effectiveProxyUrl = savedProxy ?? inherited.proxyUrl;
  return ok({
    agentId,
    proxyUrl: savedProxy,
    effectiveProxyUrl,
    inheritedFromAccountId: savedProxy ? null : inherited.accountId,
  });
};

export const listOpenCodeKeys: Handler = async (ctx) => {
  requireAccountsRead(ctx);
  if (ctx.req.caller?.devicePrincipal) {
    throw new GatewayError(403, "paired devices cannot inspect local OpenCode API key configuration");
  }
  const result = await getOpenCodeKeyManager(ctx).listKeys();
  return ok(result);
};

export const checkOpenCodeKey: Handler = async (ctx) => {
  requireHumanOperatorMutation(ctx);
  const body = CheckOpenCodeKeyBodySchema.safeParse(ctx.req.body);
  if (!body.success) {
    throw new ValidationError(body.error.issues[0]?.message ?? "invalid API key check request");
  }
  const result = await getOpenCodeKeyManager(ctx).checkKey(
    body.data.providerId,
    body.data.apiKey,
  );
  return ok(result);
};

export const saveOpenCodeKey: Handler = async (ctx) => {
  requireHumanOperatorMutation(ctx);
  const startedAt = Date.now();
  const providerId = ctx.params.providerId;
  if (!providerId) {
    throw new ValidationError("missing providerId");
  }
  const body = SaveOpenCodeKeyBodySchema.safeParse(ctx.req.body);
  if (!body.success) {
    throw new ValidationError(body.error.issues[0]?.message ?? "invalid API key payload");
  }
  const result = await getOpenCodeKeyManager(ctx).saveKey(providerId, body.data.apiKey);
  if (!result.saved) {
    emitGatewayLog({
      level: "info",
      component: "gateway",
      event: "opencode.key.check_rejected",
      summary: `rejected OpenCode API key for ${result.check.providerId} (${result.check.verdict})`,
      outcome: "fail",
      duration_ms: Date.now() - startedAt,
      data: {
        provider_id: result.check.providerId,
        verdict: result.check.verdict,
      },
    });
    return {
      status: 422,
      body: {
        saved: false,
        check: result.check,
        error: {
          code: "key_check_failed",
          message: result.check.message,
          verdict: result.check.verdict,
        },
      },
    };
  }
  emitGatewayLog({
    level: "info",
    component: "gateway",
    event: "opencode.key.saved",
    summary: `saved verified OpenCode API key for ${result.check.providerId}`,
    outcome: "ok",
    duration_ms: Date.now() - startedAt,
    data: {
      provider_id: result.check.providerId,
      credential_id: result.credentialId ?? null,
    },
  });
  publishAccountsChanged();
  return ok(result);
};

export const removeOpenCodeKey: Handler = async (ctx) => {
  requireHumanOperatorMutation(ctx);
  const startedAt = Date.now();
  const providerId = ctx.params.providerId;
  if (!providerId) {
    throw new ValidationError("missing providerId");
  }
  const parsedBody =
    ctx.req.body && typeof ctx.req.body === "object"
      ? RemoveOpenCodeKeyBodySchema.safeParse(ctx.req.body)
      : { success: true as const, data: undefined };
  if (!parsedBody.success) {
    throw new ValidationError(parsedBody.error.issues[0]?.message ?? "invalid remove request");
  }
  const queryCredId = ctx.req.query?.credentialId;
  const queryIncludeOAuth = ctx.req.query?.includeOAuth;
  const credentialId = parsedBody.data?.credentialId ?? (queryCredId || undefined);
  const includeOAuth =
    parsedBody.data?.includeOAuth ??
    (queryIncludeOAuth === "1" || queryIncludeOAuth === "true");

  const result = await getOpenCodeKeyManager(ctx).removeKey(providerId, {
    credentialId,
    includeOAuth,
  });
  if (result.removed) {
    emitGatewayLog({
      level: "info",
      component: "gateway",
      event: "opencode.key.removed",
      summary: `removed OpenCode credential(s) for ${providerId}`,
      outcome: "ok",
      duration_ms: Date.now() - startedAt,
      data: {
        provider_id: providerId,
        removed_count: result.removedIds.length,
      },
    });
    publishAccountsChanged();
  }
  return ok(result);
};
