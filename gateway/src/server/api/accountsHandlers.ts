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
import { createPluginAccountsProvider, type AccountsProviderPort } from "@server/accounts/provider";
import {
  discoverRegisteredLoginHarnesses,
  getDefaultAccountLoginManager,
  validateProxyUrl,
  type AccountLoginManager,
} from "@server/accounts/loginManager";
import { enrichAccountsWithObservedQuota } from "@server/accounts/quotaMerge";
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

const AttachAccountBodySchema = z.object({
  accountId: SafeIdSchema,
  replace: z.boolean().optional().default(false),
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

function getLoginManager(ctx: HandlerCtx): AccountLoginManager {
  return ctx.deps.accountLoginManager ?? getDefaultAccountLoginManager();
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
  if (result.accounts.length > 0 && ctx.deps.canonicalDb) {
    const accounts = await enrichAccountsWithObservedQuota(result.accounts, {
      canonicalDb: ctx.deps.canonicalDb,
      provider,
    });
    return ok({ ...result, accounts });
  }
  return ok(result);
};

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
  const eventName = body.data.replace ? "account.switch" : "account.attach";
  try {
    const attachments = await getProvider(ctx).attachIdentityAccount(
      agentId,
      body.data.accountId,
      body.data.replace,
    );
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
        attachment_count: attachments.length,
      },
    });
    publishAccountsChanged();
    return ok({ attachments });
  } catch (err) {
    emitGatewayLog({
      level: "warn",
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
  try {
    const attachments = await getProvider(ctx).detachIdentityAccount(agentId, harness);
    emitGatewayLog({
      level: "info",
      component: "gateway",
      event: "account.detach",
      summary: `detached ${harness} account from ${agentId}`,
      outcome: "ok",
      agent: agentId,
      duration_ms: Date.now() - startedAt,
      data: {
        agent_id: agentId,
        harness,
        attachment_count: attachments.length,
      },
    });
    publishAccountsChanged();
    return ok({ attachments });
  } catch (err) {
    emitGatewayLog({
      level: "warn",
      component: "gateway",
      event: "account.detach",
      summary: `failed to detach ${harness} account from ${agentId}`,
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
