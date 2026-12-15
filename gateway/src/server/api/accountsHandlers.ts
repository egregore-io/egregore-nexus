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
import { enrichAccountsWithObservedQuota } from "@server/accounts/quotaMerge";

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
  return ok({ account });
};

export const pauseAccount: Handler = async (ctx) => {
  requireHumanOperatorMutation(ctx);
  const id = parseParam(ctx.params.id, SafeIdSchema, "account id");
  const account = await getProvider(ctx).pauseAccount(id);
  return ok({ account });
};

export const resumeAccount: Handler = async (ctx) => {
  requireHumanOperatorMutation(ctx);
  const id = parseParam(ctx.params.id, SafeIdSchema, "account id");
  const account = await getProvider(ctx).resumeAccount(id);
  return ok({ account });
};

export const refreshAccountUsage: Handler = async (ctx) => {
  requireHumanOperatorMutation(ctx);
  const id = parseParam(ctx.params.id, SafeIdSchema, "account id");
  const account = await getProvider(ctx).refreshUsage(id);
  return ok({ account });
};

export const attachIdentityAccount: Handler = async (ctx) => {
  requireHumanOperatorMutation(ctx);
  const agentId = parseParam(ctx.params.agentId, SafeIdSchema, "agentId");
  const body = AttachAccountBodySchema.safeParse(ctx.req.body);
  if (!body.success) {
    throw new ValidationError(body.error.issues[0]?.message ?? "invalid attach request");
  }
  const attachments = await getProvider(ctx).attachIdentityAccount(
    agentId,
    body.data.accountId,
    body.data.replace,
  );
  return ok({ attachments });
};

export const detachIdentityAccount: Handler = async (ctx) => {
  requireHumanOperatorMutation(ctx);
  const agentId = parseParam(ctx.params.agentId, SafeIdSchema, "agentId");
  const harness = parseParam(ctx.params.harness, HarnessSchema, "harness");
  const attachments = await getProvider(ctx).detachIdentityAccount(agentId, harness);
  return ok({ attachments });
};
