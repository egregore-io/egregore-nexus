/**
 * Gateway HTTP handlers for the first-class routed Lens store (`/api/v1/lens/store/*`):
 * - `POST /api/v1/lens/store/read`                  -> `lens.store.read`
 * - `POST /api/v1/lens/store/batch`                 -> `lens.store.batch`
 * - `GET  /api/v1/lens/store/receipts/:mutationId`  -> `lens.store.receipt`
 * - `GET  /api/v1/lens/store/changes`               -> `lens.store.changes`
 *
 * Security invariants:
 * - Every route requires an authenticated Gateway caller mapped via `daemonIpcCallerFor`
 *   (preserving verified paired device, owner passkey, local operator, or agent principal).
 * - Table definitions live inside the storage backend itself (no client schema endpoint).
 * - Zero SQL or SQLite-specific types/errors cross this boundary.
 * - Structured conflict/forbidden responses (`stale_revision`, `duplicate_mutation_id` +
 *   receipt, `mutation_id_conflict`, `constraint_violation`, `forbidden`) map cleanly to HTTP
 *   409 / 403 / 400 / 429.
 */
import { Kind, Tier } from "@shared/types";
import { callDaemonQuery, DaemonIpcError } from "@server/daemon/ipc";
import { hasFullOperatorDelegation } from "@server/permissions/authorize";
import { daemonIpcCallerFor } from "./daemonQueryCaller";
import {
  GatewayError,
  ValidationError,
  fail,
  ok,
  type GatewayCallerIdentity,
  type Handler,
  type HandlerCtx,
  type ApiResponse,
} from "./http";

const IPC_INVALID_PARAMS = -32602;
const IPC_UNAUTHORIZED = -32001;
const IPC_FORBIDDEN = -32015;
const IPC_NOT_FOUND = -32003;
const IPC_CONFLICT = -32012;
const IPC_QUEUE_FULL = -32010;

function mapLensIpcError(err: unknown): ApiResponse {
  if (err instanceof DaemonIpcError) {
    const data =
      err.data && typeof err.data === "object"
        ? (err.data as Record<string, unknown>)
        : undefined;
    const kind = typeof data?.kind === "string" ? data.kind : undefined;
    switch (err.code) {
      case IPC_INVALID_PARAMS:
        return fail(400, err.message, kind ?? "invalid_params", data);
      case IPC_UNAUTHORIZED:
        return fail(401, err.message, kind ?? "unauthorized", data);
      case IPC_FORBIDDEN:
        return fail(403, err.message, kind ?? "forbidden", data);
      case IPC_NOT_FOUND:
        return fail(404, err.message, kind ?? "not_found", data);
      case IPC_CONFLICT:
        return fail(409, err.message, kind ?? "conflict", data);
      case IPC_QUEUE_FULL:
        return fail(429, err.message, kind ?? "rate_limited", data);
      default:
        throw err;
    }
  }
  throw err;
}

function requireJsonObject(body: unknown, label: string): Record<string, unknown> {
  if (!body || typeof body !== "object" || Array.isArray(body)) {
    throw new ValidationError(`${label} body must be a JSON object`);
  }
  return body as Record<string, unknown>;
}

function parseOptionalInt(raw: string | undefined, label: string): number | undefined {
  if (raw === undefined || raw === "") return undefined;
  const n = Number(raw);
  if (!Number.isInteger(n) || n < 0) {
    throw new ValidationError(`${label} must be a non-negative integer`);
  }
  return n;
}

function enforceLensStoreCaller(
  caller: GatewayCallerIdentity | undefined,
  mode: "read" | "write",
): GatewayCallerIdentity {
  if (!caller) {
    throw new GatewayError(401, "lens store routes require an authenticated user caller");
  }
  if (hasFullOperatorDelegation(caller)) {
    return caller;
  }
  if (caller.kind !== Kind.Human || caller.agentId !== undefined || caller.tier === Tier.System) {
    throw new GatewayError(
      403,
      "lens store routes require a verified human user identity or a registered full_operator system program (agents and plain system callers are refused)",
      "forbidden",
    );
  }
  if (caller.devicePrincipal) {
    const scopes = caller.devicePrincipal.scopes;
    if (mode === "write") {
      if (!scopes.has("operate") && !scopes.has("message")) {
        throw new GatewayError(
          403,
          "read-only paired device cannot mutate the Lens store (requires 'operate' or 'message' scope)",
          "forbidden",
        );
      }
    } else if (!scopes.has("read") && !scopes.has("operate") && !scopes.has("message")) {
      throw new GatewayError(
        403,
        "paired device lacks 'read' scope for the Lens store",
        "forbidden",
      );
    }
  }
  return caller;
}

async function callLensStore(
  ctx: HandlerCtx,
  mode: "read" | "write",
  method: string,
  params: Record<string, unknown>,
): Promise<ApiResponse> {
  const verified = enforceLensStoreCaller(ctx.req.caller, mode);
  const baseCaller = await daemonIpcCallerFor(verified);
  // `toDeviceDaemonIpcCaller` sets `access: "device"` for `device_authority.rs`; for `lens.store.*`
  // forward the verified paired-device scopes explicitly so daemon-side scope checks match 1:1.
  const caller = verified.devicePrincipal
    ? { ...baseCaller, access: ["device", ...verified.devicePrincipal.scopes].join(",") }
    : baseCaller;
  try {
    const result = await callDaemonQuery<Record<string, unknown>>(method, params, caller);
    return ok(result);
  } catch (err) {
    return mapLensIpcError(err);
  }
}

export const readLensStore: Handler = async (ctx) => {
  const body = requireJsonObject(ctx.req.body, "lens read");
  return callLensStore(ctx, "read", "lens.store.read", body);
};

export const batchLensStore: Handler = async (ctx) => {
  const body = requireJsonObject(ctx.req.body, "lens batch");
  return callLensStore(ctx, "write", "lens.store.batch", body);
};

export const getLensReceipt: Handler = async (ctx) => {
  const mutationId = (ctx.params.mutationId ?? "").trim();
  if (!mutationId) {
    throw new ValidationError("mutationId path parameter is required");
  }
  return callLensStore(ctx, "read", "lens.store.receipt", { mutationId });
};

export const getLensChanges: Handler = async (ctx) => {
  const subject = ctx.req.query.subject?.trim() || undefined;
  const afterSeq = parseOptionalInt(ctx.req.query.afterSeq, "afterSeq") ?? 0;
  const waitMs = parseOptionalInt(ctx.req.query.waitMs, "waitMs");
  const limit = parseOptionalInt(ctx.req.query.limit, "limit");
  const expectedBootEpoch = ctx.req.query.expectedBootEpoch?.trim() || undefined;
  if (waitMs !== undefined && waitMs > 25_000) {
    throw new GatewayError(400, "waitMs cannot exceed 25000", "invalid_params");
  }
  return callLensStore(ctx, "read", "lens.store.changes", {
    ...(subject ? { subject } : {}),
    afterSeq,
    ...(waitMs !== undefined ? { waitMs } : {}),
    ...(limit !== undefined ? { limit } : {}),
    ...(expectedBootEpoch ? { expectedBootEpoch } : {}),
  });
};
