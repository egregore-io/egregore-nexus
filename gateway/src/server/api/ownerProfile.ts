// Operator-private owner profile endpoints: `GET /owner/profile`, `PATCH /owner/profile`.
//
// Email and peer-visibility live strictly in core's `owner_profile` table (never in
// `agents.metadata_json`), so local agents cannot read or mutate them. Renaming updates
// `agents.name`, `operator.json`, and Gateway's `owner_name` labels keyed by `owner_agent_id`.
import { z } from "zod";

import { Kind, Locality, Tier } from "@shared/types/contracts.gen";
import { callDaemonQuery, GATEWAY_SERVICE_IPC_CALLER } from "@server/daemon/ipc";
import { sharedDeviceSessionHub } from "@server/devices/sessionHub";
import { gatewayPeerLinkManager } from "@server/peer/registry";
import { broadcastOwnerCredentialsToOwnerPeers } from "@server/peer/sessionProxy";
import { updateGatewayOwnerDisplayName } from "@server/store/ownerIdBackfill";
import { GatewayError, fail, ok, type ApiDeps, type Handler } from "./http";

const patchOwnerProfileSchema = z
  .object({
    name: z.string().trim().min(1).max(80).optional(),
    email: z.string().trim().max(254).nullable().optional(),
    shareEmailWithPeers: z.boolean().optional(),
  })
  .strict();

export interface OwnerProfileResult {
  ownerId: string;
  name: string;
  email: string | null;
  shareEmailWithPeers: boolean;
  updatedAtMs: number | null;
  renamed?: boolean;
}

let cachedLocalOwnerProfile: { email: string | null; shareEmailWithPeers: boolean } | null = null;

export function getCachedLocalOwnerProfile(): { email: string | null; shareEmailWithPeers: boolean } | null {
  return cachedLocalOwnerProfile;
}

export function setCachedLocalOwnerProfile(
  profile: { email?: string | null; shareEmailWithPeers?: boolean } | null,
): void {
  cachedLocalOwnerProfile = profile
    ? {
        email: profile.email ?? null,
        shareEmailWithPeers: Boolean(profile.shareEmailWithPeers),
      }
    : null;
}

type Caller = Parameters<Handler>[0]["req"]["caller"];

function isOperatorCaller(caller: Caller): boolean {
  return Boolean(caller)
    && caller!.kind !== Kind.Agent
    && caller!.tier === Tier.Admin
    && caller!.locality === Locality.Local
    && !caller!.devicePrincipal
    && !["device", "peer", "peer:owner", "guest"].includes(caller!.access ?? "");
}

function refused() {
  return fail(403, "owner profile is available only to the local operator", "forbidden");
}

function daemonCode(error: unknown): number | undefined {
  const code = (error as { code?: unknown } | null)?.code;
  return typeof code === "number" ? code : undefined;
}

async function callDaemon<T>(
  deps: ApiDeps,
  method: string,
  params: object,
  caller: Caller,
): Promise<T> {
  if (!deps.daemonQuery) throw new GatewayError(503, "daemon IPC query is unavailable");
  try {
    return await deps.daemonQuery<T>(method, JSON.parse(JSON.stringify(params)), caller);
  } catch (error) {
    const code = daemonCode(error);
    if (error instanceof GatewayError || code === undefined) throw error;
    throw new GatewayError(code, error instanceof Error ? error.message : "daemon query failed");
  }
}

export const getOwnerProfile: Handler = async ({ deps, req }) => {
  if (!isOperatorCaller(req.caller)) return refused();
  const profile = await callDaemon<OwnerProfileResult>(deps, "owner.profile.get", {}, req.caller);
  setCachedLocalOwnerProfile(profile);
  return ok(profile);
};

/**
 * Fetch the currently share-gated owner email from the daemon using the Gateway service principal.
 * The daemon enforces `share_email_with_peers` and returns `null` when unshared. Any error or
 * uncertainty returns `null` so peer frames omit `ownerEmail` rather than sending stale data.
 */
export async function fetchSharedOwnerEmailFromDaemon(
  nexusHome: string,
): Promise<{ email: string | null; shareEmailWithPeers: boolean } | null> {
  try {
    const res = await callDaemonQuery<{ ownerEmail?: string | null }>(
      "owner.profile.sharedEmail",
      {},
      GATEWAY_SERVICE_IPC_CALLER,
      { nexusHome, timeoutMs: 1_000 },
    );
    const email = typeof res?.ownerEmail === "string" && res.ownerEmail.trim()
      ? res.ownerEmail.trim()
      : null;
    const profile = { email, shareEmailWithPeers: Boolean(email) };
    setCachedLocalOwnerProfile(profile);
    return profile;
  } catch {
    return null;
  }
}

export const patchOwnerProfile: Handler = async ({ deps, req }) => {
  if (!isOperatorCaller(req.caller)) return refused();
  const parsed = patchOwnerProfileSchema.safeParse(req.body ?? {});
  if (!parsed.success) {
    return fail(400, parsed.error.issues[0]?.message ?? "invalid owner profile update", "invalid_params");
  }
  const updated = await callDaemon<OwnerProfileResult>(
    deps,
    "owner.profile.update",
    parsed.data,
    req.caller,
  );
  // Update cache immediately after daemon commit so revocation takes effect even if label sync fails.
  setCachedLocalOwnerProfile(updated);
  if (updated.renamed && deps.canonicalDb) {
    const db = await deps.canonicalDb();
    await updateGatewayOwnerDisplayName(db, updated.ownerId, updated.name, updated.updatedAtMs ?? Date.now());
    const manager = gatewayPeerLinkManager();
    if (manager) {
      await manager.broadcastLocalOwnerProfile(updated.name).catch(() => undefined);
      await broadcastOwnerCredentialsToOwnerPeers(manager, db, {
        deviceSessionHub: sharedDeviceSessionHub,
      }).catch(() => undefined);
    }
  } else if (parsed.data.email !== undefined || parsed.data.shareEmailWithPeers !== undefined) {
    const manager = gatewayPeerLinkManager();
    if (manager) {
      await manager.broadcastLocalOwnerProfile(updated.name).catch(() => undefined);
    }
  }
  return ok(updated);
};
