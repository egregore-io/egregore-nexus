/**
 * Gateway HTTP handlers for `/api/v1/jobs*` (scheduled reminders in Nexus core).
 *
 * Delegates directly to the daemon's `jobs.*` RPCs using the authenticated caller's
 * daemon IPC identity so owner/allowed-actor/operator rules are enforced identically
 * for humans, agents, and SDK clients.
 */
import { callDaemonQuery } from "@server/daemon/ipc";
import { daemonIpcCallerFor } from "./daemonQueryCaller";
import {
  GatewayError,
  ValidationError,
  ok,
  type Handler,
  type HandlerCtx,
} from "./http";

function mapDaemonJobError(err: unknown): never {
  const msg = err instanceof Error ? err.message : String(err);
  if (msg.toLowerCase().includes("forbidden")) {
    throw new GatewayError(403, msg);
  }
  if (msg.toLowerCase().includes("not found")) {
    throw new GatewayError(404, msg);
  }
  throw new ValidationError(msg);
}

async function callJobRpc(
  ctx: HandlerCtx,
  method: string,
  params: Record<string, unknown>,
): Promise<Record<string, unknown>> {
  const caller = await daemonIpcCallerFor(ctx.req.caller);
  try {
    const res = await callDaemonQuery<Record<string, unknown>>(method, params, caller);
    return res ?? {};
  } catch (err) {
    mapDaemonJobError(err);
  }
}

function requireJobId(ctx: HandlerCtx): string {
  const id = String(ctx.params.id ?? "").trim();
  if (!id || id.length > 128) {
    throw new ValidationError("job id is required");
  }
  return id;
}

export const listJobs: Handler = async (ctx) => {
  return ok(await callJobRpc(ctx, "jobs.list", {}));
};

export const getJob: Handler = async (ctx) => {
  const id = requireJobId(ctx);
  return ok(await callJobRpc(ctx, "jobs.get", { id }));
};

export const createJob: Handler = async (ctx) => {
  const body =
    ctx.req.body && typeof ctx.req.body === "object" && !Array.isArray(ctx.req.body)
      ? (ctx.req.body as Record<string, unknown>)
      : {};
  return ok(await callJobRpc(ctx, "jobs.create", body), 201);
};

export const updateJob: Handler = async (ctx) => {
  const id = requireJobId(ctx);
  const body =
    ctx.req.body && typeof ctx.req.body === "object" && !Array.isArray(ctx.req.body)
      ? (ctx.req.body as Record<string, unknown>)
      : {};
  return ok(await callJobRpc(ctx, "jobs.update", { ...body, id }));
};

export const deleteJob: Handler = async (ctx) => {
  const id = requireJobId(ctx);
  return ok(await callJobRpc(ctx, "jobs.delete", { id }));
};

export const pauseJob: Handler = async (ctx) => {
  const id = requireJobId(ctx);
  return ok(await callJobRpc(ctx, "jobs.pause", { id }));
};

export const resumeJob: Handler = async (ctx) => {
  const id = requireJobId(ctx);
  return ok(await callJobRpc(ctx, "jobs.resume", { id }));
};

export const runJobNow: Handler = async (ctx) => {
  const id = requireJobId(ctx);
  return ok(await callJobRpc(ctx, "jobs.runNow", { id }));
};

export const listJobRuns: Handler = async (ctx) => {
  const id = requireJobId(ctx);
  const rawLimit = ctx.req.query.limit;
  const limit = rawLimit ? Number(rawLimit) : undefined;
  return ok(
    await callJobRpc(ctx, "jobs.runs", {
      id,
      ...(Number.isFinite(limit) ? { limit } : {}),
    }),
  );
};
