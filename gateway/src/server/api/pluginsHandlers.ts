/**
 * Local human-operator-only Gateway HTTP handlers for `/api/v1/plugins*` (T-1866 / T-1858).
 *
 * Security invariants:
 * - Every route (list, enable, disable, upgrade, remove) enforces strict human local operator
 *   authority (`!isPrivilegedAgent`, `kind === Kind.Human`, `agentId === undefined`,
 *   `!caller.devicePrincipal`, `authorize(caller, "mcp.policy")`, `isHumanOperator(caller)`).
 * - Delegates directly to the daemon's T-1866 zero-restart `plugin.*` control IPC so Lens Auth
 *   Manager operates with zero CLI steps and zero daemon restarts.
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
import { callDaemonQuery, type DaemonIpcCaller } from "@server/daemon/ipc";
import { setIdentitiesPluginActive } from "@server/read/identitiesPluginPresence";

async function updateIdentitiesPluginCacheIfRelevant(
  ctx: HandlerCtx,
  pluginId: string,
  active: boolean,
  result: Record<string, unknown>,
): Promise<void> {
  const manifest = (result.plugin as { manifest?: { capabilities?: unknown; storage?: { exports?: Array<{ name?: unknown }> } } } | undefined)?.manifest;
  const caps = Array.isArray(manifest?.capabilities) ? manifest.capabilities : [];
  const exports = Array.isArray(manifest?.storage?.exports) ? manifest.storage.exports : [];
  const isIdentities =
    pluginId === "identities"
    || caps.includes("identities.carrier")
    || exports.some((e) => e?.name === "identities_directory_v1");
  if (!isIdentities || !ctx.deps.canonicalDb) return;
  const db = await Promise.resolve().then(() => ctx.deps.canonicalDb!()).catch(() => undefined);
  if (db) setIdentitiesPluginActive(db, active);
}

const PluginIdSchema = z
  .string()
  .trim()
  .min(1)
  .max(64)
  .regex(/^[a-z0-9][a-z0-9._-]*$/, "invalid plugin id");

const EnableBodySchema = z
  .object({
    yes: z.boolean().optional().default(true),
  })
  .optional()
  .default({ yes: true });

const UpgradeBodySchema = z.object({
  source: z.string().trim().min(1).max(1024),
  sha256: z.string().trim().length(64).optional(),
  yes: z.boolean().optional().default(true),
});

const RemoveBodySchema = z
  .object({
    purgeData: z.boolean().optional().default(false),
    purge: z.boolean().optional(),
  })
  .optional()
  .default({ purgeData: false });

const LOCAL_OPERATOR_DAEMON_CALLER: DaemonIpcCaller = Object.freeze({
  name: "local-operator",
  project: "default",
  sessionId: "local-operator",
  runtimeId: "local-operator",
  kind: "human",
  locality: "local",
  tier: "admin",
});

function requireHumanLocalOperator(ctx: HandlerCtx): void {
  const caller = ctx.req.caller;
  if (!caller) {
    throw new GatewayError(401, "authentication required");
  }
  if (isPrivilegedAgent(caller) || caller.kind !== Kind.Human || caller.agentId !== undefined) {
    throw new GatewayError(
      403,
      "plugin lifecycle operations require human local operator authority (agents including privileged agents are denied)",
    );
  }
  if (caller.devicePrincipal) {
    throw new GatewayError(403, "device principals cannot manage Nexus plugins");
  }
  const decision = authorize(caller, "mcp.policy");
  if (!decision.allow) {
    throw new GatewayError(403, decision.message);
  }
  if (!isHumanOperator(caller)) {
    throw new GatewayError(403, "requires human local operator authority");
  }
}

function parsePluginId(raw: string | undefined): string {
  const parsed = PluginIdSchema.safeParse(raw);
  if (!parsed.success) {
    throw new ValidationError(parsed.error.issues[0]?.message ?? "invalid plugin id");
  }
  return parsed.data;
}

export const listPlugins: Handler = async (ctx) => {
  requireHumanLocalOperator(ctx);
  const result = await callDaemonQuery<Record<string, unknown>>(
    "plugin.list",
    {},
    LOCAL_OPERATOR_DAEMON_CALLER,
  );
  return ok(result);
};

export const enablePlugin: Handler = async (ctx) => {
  requireHumanLocalOperator(ctx);
  const pluginId = parsePluginId(ctx.params.id);
  const body = EnableBodySchema.safeParse(ctx.req.body ?? {});
  if (!body.success) {
    throw new ValidationError(body.error.issues[0]?.message ?? "invalid enable payload");
  }
  const result = await callDaemonQuery<Record<string, unknown>>(
    "plugin.enable",
    { pluginId, yes: body.data.yes },
    LOCAL_OPERATOR_DAEMON_CALLER,
  );
  await updateIdentitiesPluginCacheIfRelevant(ctx, pluginId, true, result);
  return ok(result);
};

export const disablePlugin: Handler = async (ctx) => {
  requireHumanLocalOperator(ctx);
  const pluginId = parsePluginId(ctx.params.id);
  const result = await callDaemonQuery<Record<string, unknown>>(
    "plugin.disable",
    { pluginId },
    LOCAL_OPERATOR_DAEMON_CALLER,
  );
  await updateIdentitiesPluginCacheIfRelevant(ctx, pluginId, false, result);
  return ok(result);
};

export const upgradePlugin: Handler = async (ctx) => {
  requireHumanLocalOperator(ctx);
  const pluginId = parsePluginId(ctx.params.id);
  const body = UpgradeBodySchema.safeParse(ctx.req.body ?? {});
  if (!body.success) {
    throw new ValidationError(body.error.issues[0]?.message ?? "invalid upgrade payload");
  }
  const result = await callDaemonQuery<Record<string, unknown>>(
    "plugin.upgrade",
    {
      pluginId,
      source: body.data.source,
      ...(body.data.sha256 ? { sha256: body.data.sha256 } : {}),
      yes: body.data.yes,
    },
    LOCAL_OPERATOR_DAEMON_CALLER,
  );
  return ok(result);
};

export const removePlugin: Handler = async (ctx) => {
  requireHumanLocalOperator(ctx);
  const pluginId = parsePluginId(ctx.params.id);
  const body = RemoveBodySchema.safeParse(ctx.req.body ?? {});
  if (!body.success) {
    throw new ValidationError(body.error.issues[0]?.message ?? "invalid remove payload");
  }
  const purge = body.data.purge ?? body.data.purgeData ?? false;
  const result = await callDaemonQuery<Record<string, unknown>>(
    "plugin.remove",
    { pluginId, purge },
    LOCAL_OPERATOR_DAEMON_CALLER,
  );
  await updateIdentitiesPluginCacheIfRelevant(ctx, pluginId, false, result);
  return ok(result);
};
