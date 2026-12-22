import { randomBytes } from "node:crypto";

import type { Client } from "@libsql/client";
import { Kind, Locality, Tier } from "@shared/types";
import type {
  GatewayCallerIdentity,
  PrincipalScope,
} from "@server/api/http";
import { principalHasScope, tierFromToken } from "@server/auth/principal";
import { localOperatorCaller } from "@server/auth/webAuthMode";
import {
  lookupCredential,
  mintCredential,
  revokeCredential,
  revokeCredentialFamily,
  touchCredential,
  verifyCredential,
  type CredentialRow,
} from "@server/identity/credentials";
import { dottedEntityKind, parseEntityKind } from "@server/identity/entityKind";

const ACCESS_PREFIX = "nx_at";
const REFRESH_PREFIX = "nx_rt";
const DEFAULT_ACCESS_TTL_MS = 15 * 60_000;
const DEFAULT_REFRESH_TTL_MS = 30 * 24 * 60 * 60_000;
/** T-1635: overlap grace window for proactively rotated local-operator bearers so active observe WSs do not drop. */
export const DEFAULT_LOCAL_OPERATOR_ROTATION_GRACE_MS = 60_000;

export class BearerTokenError extends Error {
  constructor(
    readonly status: number,
    message: string,
  ) {
    super(message);
    this.name = "BearerTokenError";
  }
}

export interface BearerDeps {
  db: Client;
  now: () => number;
  genId?: () => string;
  randomSecret?: (prefix: string) => string;
  /** Override overlap grace window (ms) for rotated local-operator bearers (default 60s). */
  localOperatorRotationGraceMs?: number;
}

export interface IssueBearerInput {
  actor: GatewayCallerIdentity;
  scopes: PrincipalScope[];
  ttlMs?: number;
  refreshTtlMs?: number;
}

export interface BearerTokenIssue {
  tokenId: string;
  familyId: string;
  accessToken: string;
  refreshToken: string;
  expiresAt: number;
  refreshExpiresAt: number;
  scopes: PrincipalScope[];
  tier: string;
}

export interface IssueOperatorBearerInput {
  name: string;
  project?: string;
  scopes: PrincipalScope[];
  ttlMs?: number;
  refreshTtlMs?: number;
}

export async function issueBearerToken(
  input: IssueBearerInput,
  deps: BearerDeps,
): Promise<BearerTokenIssue> {
  const now = deps.now();
  const scopes = normalizeScopes(input.scopes);
  if (scopes.length === 0) {
    throw new BearerTokenError(400, "at least one scope is required");
  }
  for (const scope of scopes) {
    if (!principalHasScope(input.actor, scope)) {
      throw new BearerTokenError(403, `scope not allowed: ${scope}`);
    }
  }

  const tokenId = `bt_${newId(deps)}`;
  const familyId = `bf_${newId(deps)}`;
  const tier = input.actor.tier ?? Tier.Agent;
  return mintPair(
    deps,
    {
      tokenId,
      familyId,
      actorName: input.actor.name,
      actorProject: input.actor.project,
      actorKind: dottedEntityKind(
        input.actor.locality ?? Locality.Local,
        input.actor.kind ?? Kind.Human,
      ),
      actorTier: tier,
      actorSessionId: input.actor.sessionId ?? null,
      actorAgentId: input.actor.agentId ?? null,
      actorRuntimeId: input.actor.runtimeId ?? input.actor.sessionId ?? null,
      actorClientKey: input.actor.clientKey ?? null,
      scopes,
      principalId: input.actor.principalId ?? input.actor.id ?? `bearer:${tokenId}`,
    },
    {
      now,
      expiresAt: now + positive(input.ttlMs, DEFAULT_ACCESS_TTL_MS),
      refreshExpiresAt: now + positive(input.refreshTtlMs, DEFAULT_REFRESH_TTL_MS),
    },
  );
}

interface PairSpec {
  tokenId: string;
  familyId: string;
  actorName: string;
  actorProject: string;
  actorKind: string;
  actorTier: string;
  actorSessionId: string | null;
  actorAgentId: string | null;
  actorRuntimeId: string | null;
  actorClientKey: string | null;
  scopes: PrincipalScope[];
  principalId: string;
}

/** One access (`bearer`) and one `refresh` credential, linked by token id and family id. */
async function mintPair(
  deps: BearerDeps,
  spec: PairSpec,
  times: { now: number; expiresAt: number; refreshExpiresAt: number },
): Promise<BearerTokenIssue> {
  const accessToken = newSecret(ACCESS_PREFIX, deps);
  const refreshToken = newSecret(REFRESH_PREFIX, deps);
  const metadata = {
    token_id: spec.tokenId,
    family_id: spec.familyId,
    actor_name: spec.actorName,
    actor_project: spec.actorProject,
    actor_kind: spec.actorKind,
    actor_tier: spec.actorTier,
    actor_session_id: spec.actorSessionId,
    actor_agent_id: spec.actorAgentId,
    actor_runtime_id: spec.actorRuntimeId,
    actor_client_key: spec.actorClientKey,
    refresh_expires_at: times.refreshExpiresAt,
  };
  await mintCredential(deps.db, {
    kind: "bearer",
    principalId: spec.principalId,
    scopes: spec.scopes,
    ttlMs: times.expiresAt - times.now,
    now: times.now,
    credentialId: spec.tokenId,
    metadata,
    token: accessToken,
  });
  await mintCredential(deps.db, {
    kind: "refresh",
    principalId: spec.principalId,
    scopes: spec.scopes,
    ttlMs: times.refreshExpiresAt - times.now,
    now: times.now,
    credentialId: `${spec.tokenId}_r`,
    metadata: { token_id: spec.tokenId, family_id: spec.familyId },
    token: refreshToken,
  });
  return {
    tokenId: spec.tokenId,
    familyId: spec.familyId,
    accessToken,
    refreshToken,
    expiresAt: times.expiresAt,
    refreshExpiresAt: times.refreshExpiresAt,
    scopes: spec.scopes,
    tier: spec.actorTier,
  };
}

/**
 * Mint a local first-boot operator bearer for Lens-style bridges. The chosen
 * operator name is the bus identity carried by the token; callers still request
 * explicit scopes and receive an ordinary hashed REST bearer.
 */
export async function issueOperatorBearerToken(
  input: IssueOperatorBearerInput,
  deps: BearerDeps,
): Promise<BearerTokenIssue> {
  const name = input.name.trim();
  if (!name) {
    throw new BearerTokenError(400, "name is required");
  }
  const project = input.project?.trim() || "default";
  return issueBearerToken(
    {
      actor: {
        ...localOperatorCaller(project),
        name,
      },
      scopes: input.scopes,
      ttlMs: input.ttlMs,
      refreshTtlMs: input.refreshTtlMs,
    },
    deps,
  );
}

export async function currentBearer(
  accessToken: string,
  deps: BearerDeps,
  options?: { allowRotatedGrace?: boolean },
): Promise<GatewayCallerIdentity | null> {
  const now = deps.now();
  const row = await verifyCredential(deps.db, accessToken, { now, kind: "bearer" });
  if (!row) return null;
  if (row.metadata.rotated_at != null && !options?.allowRotatedGrace) {
    return null;
  }
  // Best-effort `last_used_at` touch (matching `human.ts:487`): transient write-budget
  // contention must never turn an already-verified valid bearer into a false 401.
  await touchCredential(deps.db, row.credentialId, now).catch(() => undefined);
  return rowToPrincipal(row);
}

export async function refreshBearerToken(
  refreshToken: string,
  deps: BearerDeps,
): Promise<BearerTokenIssue> {
  const row = await lookupCredential(deps.db, refreshToken);
  if (!row || row.kind !== "refresh") throw new BearerTokenError(401, "invalid refresh token");
  const familyId = String(row.metadata.family_id ?? "");
  const tokenId = String(row.metadata.token_id ?? "");

  const now = deps.now();
  if (row.revokedAt != null) {
    await revokeCredentialFamily(deps.db, familyId, now);
    throw new BearerTokenError(401, "refresh token was already used or revoked");
  }
  if (row.expiresAt != null && row.expiresAt <= now) {
    await revokeCredentialFamily(deps.db, familyId, now);
    throw new BearerTokenError(401, "refresh token expired");
  }

  // Single use: the presented refresh token is spent before the next pair exists.
  await revokeCredential(deps.db, row.credentialId, now);

  const access = await deps.db.execute({
    sql: "SELECT metadata_json, expires_at FROM gateway_credentials WHERE credential_id = ? AND kind = 'bearer'",
    args: [tokenId],
  });
  const accessRow = access.rows[0];
  const meta = parseMeta(accessRow?.metadata_json);
  const existingExpiresAt = accessRow?.expires_at != null ? Number(accessRow.expires_at) : null;
  const actorEntityKind = parseEntityKind(String(meta.actor_kind ?? ""));
  const actorTier = String(meta.actor_tier ?? Tier.Agent);
  const isLocalOperator =
    actorEntityKind.locality === Locality.Local &&
    actorEntityKind.kind === Kind.Human &&
    actorTier === Tier.Admin;
  const graceMs = deps.localOperatorRotationGraceMs ?? DEFAULT_LOCAL_OPERATOR_ROTATION_GRACE_MS;

  if (isLocalOperator && graceMs > 0 && existingExpiresAt != null && existingExpiresAt > now) {
    // T-1635: shorten the superseded local-operator access token to a bounded overlap grace
    // window (never extending past its original expiry) instead of immediately revoking it.
    // Explicit revokeBearerToken() and refresh-token reuse still revoke the family immediately.
    const graceExpiresAt = Math.min(existingExpiresAt, now + graceMs);
    await deps.db.execute({
      sql: "UPDATE gateway_credentials SET expires_at = ?, metadata_json = ? WHERE credential_id = ? AND kind = 'bearer' AND revoked_at IS NULL",
      args: [graceExpiresAt, JSON.stringify({ ...meta, rotated_at: now }), tokenId],
    });
  } else {
    await revokeCredential(deps.db, tokenId, now);
  }
  return mintPair(
    deps,
    {
      tokenId: `bt_${newId(deps)}`,
      familyId,
      actorName: String(meta.actor_name ?? ""),
      actorProject: String(meta.actor_project ?? ""),
      actorKind: dottedEntityKind(actorEntityKind.locality, actorEntityKind.kind),
      actorTier,
      actorSessionId: strOrNull(meta.actor_session_id),
      actorAgentId: strOrNull(meta.actor_agent_id),
      actorRuntimeId: strOrNull(meta.actor_runtime_id),
      actorClientKey: strOrNull(meta.actor_client_key),
      scopes: normalizeScopes(row.scopes),
      principalId: row.principalId,
    },
    {
      now,
      expiresAt: now + DEFAULT_ACCESS_TTL_MS,
      refreshExpiresAt: row.expiresAt ?? now + DEFAULT_REFRESH_TTL_MS,
    },
  );
}

export async function revokeBearerToken(
  tokenId: string,
  deps: BearerDeps,
): Promise<boolean> {
  const now = deps.now();
  const revoked = await revokeCredential(deps.db, tokenId, now);
  await revokeCredential(deps.db, `${tokenId}_r`, now);
  return revoked;
}

function parseMeta(raw: unknown): Record<string, unknown> {
  try {
    const parsed = JSON.parse(String(raw ?? "{}")) as unknown;
    return parsed && typeof parsed === "object" ? (parsed as Record<string, unknown>) : {};
  } catch {
    return {};
  }
}

function strOrNull(value: unknown): string | null {
  return typeof value === "string" && value ? value : null;
}

function rowToPrincipal(row: CredentialRow): GatewayCallerIdentity {
  const m = row.metadata;
  const entityKind = parseEntityKind(String(m.actor_kind ?? ""));
  const tokenId = row.credentialId;
  const sessionId = strOrNull(m.actor_session_id);
  const agentId = strOrNull(m.actor_agent_id);
  const runtimeId = strOrNull(m.actor_runtime_id);
  const clientKey = strOrNull(m.actor_client_key);
  return {
    id: `bearer:${tokenId}`,
    name: String(m.actor_name ?? ""),
    project: String(m.actor_project ?? ""),
    kind: entityKind.kind,
    locality: entityKind.locality,
    tier: parseTier(String(m.actor_tier ?? "")),
    credentialFacet: "machine",
    scopes: normalizeScopes(row.scopes),
    tokenId,
    expiresAt: row.expiresAt ?? 0,
    ...(sessionId ? { sessionId } : {}),
    ...(agentId ? { agentId } : {}),
    ...(runtimeId ? { runtimeId } : {}),
    ...(clientKey ? { clientKey } : {}),
  };
}

function normalizeScopes(scopes: PrincipalScope[]): PrincipalScope[] {
  return [...new Set(scopes.map((s) => s.trim()).filter(Boolean))].sort();
}

function parseTier(value: string): Tier {
  return tierFromToken(value);
}

function positive(value: number | undefined, fallback: number): number {
  return typeof value === "number" && Number.isFinite(value) && value > 0
    ? value
    : fallback;
}

function newId(deps: BearerDeps): string {
  return deps.genId?.() ?? randomBytes(12).toString("base64url");
}

function newSecret(prefix: string, deps: BearerDeps): string {
  return deps.randomSecret?.(prefix) ?? `${prefix}_${randomBytes(32).toString("base64url")}`;
}
