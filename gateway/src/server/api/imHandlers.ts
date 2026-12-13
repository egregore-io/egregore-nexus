// Admin REST for the IM messaging core (design 5, 8). Local human operator only: IM accounts,
// their credentials (write-only), room <-> thread mappings, identity links and policy rules.
import { z } from "zod";

import { Kind, Locality, Tier } from "@shared/types";
import { principalHasScope, principalMeetsTier } from "@server/auth/principal";
import {
  createImAccount,
  deleteImAccount,
  getImAccount,
  listImAccounts,
  setImAccountConfig,
  setImAccountEnabled,
  type ImAccount,
} from "@server/im/accounts";
import {
  ensureOperatorLinkPrincipal,
  linkImIdentity,
  listImIdentityLinks,
  LOCAL_OPERATOR_LINK_PRINCIPAL_ID,
  unlinkImIdentity,
} from "@server/im/identityLinks";
import { addImPolicyRule, listImPolicyRules, removeImPolicyRule } from "@server/im/policy";
import {
  ImRoomBindingConflictError,
  ImRoomConflictError,
  listImRooms,
  mapImRoom,
  unmapImRoom,
} from "@server/im/rooms";
import {
  assertNoInlineSecretsInConfig,
  redactConfigForOutput,
  resolveAccountRuntimeCredentials,
} from "@server/im/runtimeCredentials";
import { gatewayQueryImAccount, gatewayReconcileImAccounts } from "@server/transport/registry";
import type { ApiDeps, ApiRequest, Handler } from "./http";
import { GatewayError, ok, parseBody } from "./http";

/** A local human operator only: a local agent raised to Admin tier is not an operator. */
export function requireLocalHumanOperator(req: ApiRequest): string {
  const caller = req.caller;
  if (
    !caller ||
    caller.locality !== Locality.Local ||
    (caller.kind ?? Kind.Human) !== Kind.Human ||
    caller.agentId !== undefined ||
    !principalMeetsTier(caller, Tier.Admin) ||
    !principalHasScope(caller, "admin:*")
  ) {
    throw new GatewayError(403, "requires a local human operator with admin:* scope");
  }
  return caller.name;
}

async function db(deps: ApiDeps) {
  if (!deps.canonicalDb) throw new GatewayError(503, "gateway store unavailable");
  return deps.canonicalDb();
}

/** Accounts as the API shows them: never credentials, only whether runtime env/file credentials exist. */
function publicAccount(account: ImAccount) {
  const { secretKey: _secretKey, config, ...rest } = account;
  const resolved = resolveAccountRuntimeCredentials(account);
  const hasSession = resolved.ok && Object.keys(resolved.credentials).length > 0;
  return { ...rest, config: redactConfigForOutput(config), hasSession };
}

async function reconcile(restart?: string): Promise<void> {
  try {
    await gatewayReconcileImAccounts(restart);
  } catch {
    // The row change stands; the host reports the controller state on its own.
  }
}

const configSchema = z.record(z.string(), z.unknown());
const accountIdPattern = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/;
const createAccountSchema = z.object({
  accountId: z.string().regex(accountIdPattern).optional(),
  adapter: z.string().regex(/^[a-z][a-z0-9-]{0,31}$/),
  provider: z.string().regex(/^[a-z][a-z0-9-]{0,31}$/),
  workspace: z.string().max(128).optional(),
  agentId: z.string().min(1).max(128),
  agentName: z.string().min(1).max(128),
  mode: z.enum(["personal", "relay"]).optional(),
  config: configSchema.optional(),
}).strict();
const patchAccountSchema = z.object({ config: configSchema }).strict();
const roomSchema = z.object({
  provider: z.string().min(1).max(64),
  roomId: z.string().min(1).max(256),
  threadName: z.string().min(1).max(256),
  workspace: z.string().max(128).optional(),
  direction: z.enum(["both", "in", "out"]).optional(),
}).strict();
const linkSchema = z.object({
  provider: z.string().min(1).max(64),
  imUserId: z.string().min(1).max(256),
  principalId: z.string().min(1).max(256).optional(),
  operator: z.literal(true).optional(),
}).strict().refine((v) => !!v.principalId !== !!v.operator, "give exactly one of principalId or operator");
const policySchema = z.object({
  accountId: z.string().optional(),
  subject: z.string().min(1).max(256),
  resource: z.string().min(1).max(256),
  action: z.enum(["deliver", "send"]),
  effect: z.enum(["allow", "deny"]),
}).strict();

function requireAccountId(params: Record<string, string>): string {
  const id = params.id ?? "";
  if (!accountIdPattern.test(id)) throw new GatewayError(400, "invalid IM account id");
  return id;
}

async function existingAccount(deps: ApiDeps, accountId: string): Promise<ImAccount> {
  const account = await getImAccount(await db(deps), accountId);
  if (!account) throw new GatewayError(404, `unknown IM account ${accountId}`);
  return account;
}

export const getImAccounts: Handler = async ({ req, deps }) => {
  requireLocalHumanOperator(req);
  const accounts = await listImAccounts(await db(deps));
  return ok({ accounts: accounts.map((a) => publicAccount(a)) });
};

export const postImAccount: Handler = async (ctx) => {
  requireLocalHumanOperator(ctx.req);
  const body = parseBody(ctx, createAccountSchema);
  if (body.config) {
    try {
      assertNoInlineSecretsInConfig(body.config);
    } catch (error) {
      throw new GatewayError(400, error instanceof Error ? error.message : "invalid account config");
    }
  }
  try {
    const account = await createImAccount(await db(ctx.deps), body);
    return ok({ account: publicAccount(account) }, 201);
  } catch (error) {
    if (error instanceof Error && /UNIQUE|PRIMARY KEY/i.test(error.message)) {
      throw new GatewayError(409, "an IM account with that id, or for that agent and workspace, exists");
    }
    throw error;
  }
};

export const patchImAccount: Handler = async (ctx) => {
  requireLocalHumanOperator(ctx.req);
  const accountId = requireAccountId(ctx.params);
  const body = parseBody(ctx, patchAccountSchema);
  try {
    assertNoInlineSecretsInConfig(body.config);
  } catch (error) {
    throw new GatewayError(400, error instanceof Error ? error.message : "invalid account config");
  }
  await existingAccount(ctx.deps, accountId);
  await setImAccountConfig(await db(ctx.deps), accountId, body.config);
  await reconcile();
  return ok({ account: publicAccount(await existingAccount(ctx.deps, accountId)) });
};

export const deleteImAccountHandler: Handler = async ({ req, deps, params }) => {
  requireLocalHumanOperator(req);
  const accountId = requireAccountId(params);
  await existingAccount(deps, accountId);
  await setImAccountEnabled(await db(deps), accountId, false);
  await reconcile();
  await deleteImAccount(await db(deps), accountId);
  return ok({ removed: accountId });
};

function enableHandler(enabled: boolean): Handler {
  return async ({ req, deps, params }) => {
    requireLocalHumanOperator(req);
    const accountId = requireAccountId(params);
    await existingAccount(deps, accountId);
    await setImAccountEnabled(await db(deps), accountId, enabled);
    await reconcile();
    const account = await existingAccount(deps, accountId);
    return ok({ account: publicAccount(account) });
  };
}
export const postImAccountEnable = enableHandler(true);
export const postImAccountDisable = enableHandler(false);

export const getImAccountRooms: Handler = async ({ req, params }) => {
  requireLocalHumanOperator(req);
  return ok({ rows: await adapterQuery(requireAccountId(params), "rooms") });
};

export const getImAccountRoomMembers: Handler = async ({ req, params }) => {
  requireLocalHumanOperator(req);
  const room = params.room ?? "";
  if (!room || room.length > 256) throw new GatewayError(400, "room is required");
  return ok({ rows: await adapterQuery(requireAccountId(params), "members", room) });
};

async function adapterQuery(accountId: string, op: "rooms" | "members", room?: string) {
  try {
    return await gatewayQueryImAccount(accountId, op, room);
  } catch (error) {
    throw new GatewayError(409, error instanceof Error ? error.message : "IM account is not ready");
  }
}

export const getImRooms: Handler = async ({ req, deps }) => {
  requireLocalHumanOperator(req);
  return ok({ rooms: await listImRooms(await db(deps)) });
};

export const postImRoom: Handler = async (ctx) => {
  const operator = requireLocalHumanOperator(ctx.req);
  const body = parseBody(ctx, roomSchema);
  try {
    return ok({ room: await mapImRoom(await db(ctx.deps), { ...body, createdBy: operator }) }, 201);
  } catch (error) {
    if (error instanceof ImRoomConflictError || error instanceof ImRoomBindingConflictError) {
      throw new GatewayError(409, error.message);
    }
    throw error;
  }
};

export const deleteImRoom: Handler = async ({ req, deps, params }) => {
  requireLocalHumanOperator(req);
  const removed = await unmapImRoom(await db(deps), params.provider ?? "", params.room ?? "");
  if (!removed) throw new GatewayError(404, "no such room mapping");
  return ok({ removed: true });
};

export const getImLinks: Handler = async ({ req, deps }) => {
  requireLocalHumanOperator(req);
  return ok({ links: await listImIdentityLinks(await db(deps)) });
};

/** Link an IM user to a principal, or (`operator: true`) to the local operator (design 8). */
export const postImLink: Handler = async (ctx) => {
  const operator = requireLocalHumanOperator(ctx.req);
  const body = parseBody(ctx, linkSchema);
  const store = await db(ctx.deps);
  if (body.operator) await ensureOperatorLinkPrincipal(store);
  try {
    const link = await linkImIdentity(store, {
      provider: body.provider,
      imUserId: body.imUserId,
      principalId: body.operator ? LOCAL_OPERATOR_LINK_PRINCIPAL_ID : body.principalId!,
      linkedBy: operator,
    });
    return ok({ link }, 201);
  } catch (error) {
    if (error instanceof Error && error.message.startsWith("unknown principal")) throw new GatewayError(404, error.message);
    throw error;
  }
};

export const deleteImLink: Handler = async ({ req, deps, params }) => {
  requireLocalHumanOperator(req);
  const removed = await unlinkImIdentity(await db(deps), params.provider ?? "", params.user ?? "");
  if (!removed) throw new GatewayError(404, "no such identity link");
  return ok({ removed: true });
};

export const getImPolicy: Handler = async ({ req, deps }) => {
  requireLocalHumanOperator(req);
  return ok({ rules: await listImPolicyRules(await db(deps)) });
};

export const postImPolicy: Handler = async (ctx) => {
  requireLocalHumanOperator(ctx.req);
  const body = parseBody(ctx, policySchema);
  try {
    return ok({ rule: await addImPolicyRule(await db(ctx.deps), body) }, 201);
  } catch (error) {
    if (error instanceof Error && /^unsupported IM policy/.test(error.message)) throw new GatewayError(400, error.message);
    throw error;
  }
};

export const deleteImPolicy: Handler = async ({ req, deps, params }) => {
  requireLocalHumanOperator(req);
  const removed = await removeImPolicyRule(await db(deps), params.id ?? "");
  if (!removed) throw new GatewayError(404, "no such policy rule");
  return ok({ removed: true });
};
