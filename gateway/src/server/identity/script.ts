/**
 * T-1234: the Gateway `script` credential of a system identity.
 *
 * `local.system.ensure` creates the identity in the daemon and, when it has no usable credential,
 * mints a daemon runtime credential. The Gateway spends that credential once to register the
 * identity's daemon session and keeps the session handle in the script credential's metadata (the
 * same plaintext handle a REST bearer carries; see the T-1234 record's known limits). The script
 * itself only ever holds `nx_script_*`, which one `credentials` row verifies, and revoking the
 * identity revokes it.
 */
import { Kind, Locality, Tier } from "@shared/types";

import type { GatewayCallerIdentity, PrincipalScope } from "../api/http";
import { principalMeetsTier, tierHasUserReach } from "../auth/principal";
import { ACTIONS } from "../permissions/authorize";
import {
  mintCredential,
  touchCredential,
  verifyCredential,
  type CredentialDb,
  type CredentialRow,
} from "./credentials";

export interface ScriptIdentity {
  agentId: string;
  name: string;
  project: string;
  /** The daemon session the Gateway registered for this identity. */
  sessionId: string;
  /** That session's handle, presented to the daemon on the script's behalf. */
  clientKey: string;
}

export interface ScriptBinding {
  sessionId: string;
  clientKey: string;
}

/**
 * Every scope the system tier can use, read from the one permission table: the scope of each
 * action whose tier gate a system identity passes. Admin-only actions are never included.
 */
export function systemTierScopes(): PrincipalScope[] {
  const scopes = new Set<PrincipalScope>();
  for (const rule of Object.values(ACTIONS)) {
    const passes = principalMeetsTier({ tier: Tier.System } as GatewayCallerIdentity, rule.tier)
      || (rule.userReach === true && tierHasUserReach(Tier.System));
    if (passes && rule.scope !== "admin:*") scopes.add(rule.scope);
  }
  return [...scopes].sort();
}

/** Mint the identity's script credential, revoking any earlier live one for the same identity. */
export async function issueScriptCredential(
  db: CredentialDb,
  identity: ScriptIdentity,
  opts: { now: number },
): Promise<{ token: string; credentialId: string }> {
  await revokeScriptCredentials(db, identity.agentId, opts.now);
  const minted = await mintCredential(db, {
    kind: "script",
    principalId: identity.agentId,
    scopes: systemTierScopes(),
    now: opts.now,
    metadata: {
      actor_name: identity.name,
      actor_project: identity.project,
      actor_agent_id: identity.agentId,
      actor_session_id: identity.sessionId,
      actor_client_key: identity.clientKey,
    },
  });
  return { token: minted.token, credentialId: minted.credential.credentialId };
}

/** The principal for a live script token, or null (unknown, revoked, expired, other kind). */
export async function currentScript(
  token: string,
  deps: { db: CredentialDb; now: () => number },
): Promise<GatewayCallerIdentity | null> {
  const now = deps.now();
  const row = await verifyCredential(deps.db, token, { now, kind: "script" });
  if (!row) return null;
  const principal = rowToPrincipal(row);
  if (!principal) return null;
  await touchCredential(deps.db, row.credentialId, now);
  return principal;
}

/** Revoke every live script credential of one identity; returns how many were revoked. */
export async function revokeScriptCredentials(
  db: CredentialDb,
  agentId: string,
  now: number,
): Promise<number> {
  const res = await db.execute({
    sql: `UPDATE credentials SET revoked_at = ?
          WHERE kind = 'script' AND principal_id = ? AND revoked_at IS NULL`,
    args: [now, agentId],
  });
  return Number(res.rowsAffected);
}

/** The daemon session of the identity's newest live script credential, if any. */
export async function latestScriptBinding(
  db: CredentialDb,
  agentId: string,
  now: number,
): Promise<ScriptBinding | null> {
  const res = await db.execute({
    sql: `SELECT metadata_json FROM credentials
          WHERE kind = 'script' AND principal_id = ? AND revoked_at IS NULL
            AND (expires_at IS NULL OR expires_at > ?)
          ORDER BY created_at DESC LIMIT 1`,
    args: [agentId, now],
  });
  const raw = res.rows[0]?.metadata_json;
  if (raw == null) return null;
  const meta = parseObject(raw);
  const sessionId = str(meta.actor_session_id);
  const clientKey = str(meta.actor_client_key);
  return sessionId && clientKey ? { sessionId, clientKey } : null;
}

function rowToPrincipal(row: CredentialRow): GatewayCallerIdentity | null {
  const m = row.metadata;
  const agentId = str(m.actor_agent_id);
  const sessionId = str(m.actor_session_id);
  const clientKey = str(m.actor_client_key);
  if (!agentId || !sessionId || !clientKey || agentId !== row.principalId) return null;
  return {
    id: `script:${row.credentialId}`,
    name: str(m.actor_name) ?? "",
    project: str(m.actor_project) ?? "",
    kind: Kind.Agent,
    locality: Locality.Local,
    tier: Tier.System,
    credentialFacet: "machine",
    scopes: [...row.scopes].sort(),
    tokenId: row.credentialId,
    expiresAt: row.expiresAt ?? 0,
    agentId,
    sessionId,
    runtimeId: sessionId,
    clientKey,
  };
}

function str(value: unknown): string | null {
  return typeof value === "string" && value ? value : null;
}

function parseObject(raw: unknown): Record<string, unknown> {
  try {
    const parsed = JSON.parse(String(raw)) as unknown;
    return parsed && typeof parsed === "object" ? (parsed as Record<string, unknown>) : {};
  } catch {
    return {};
  }
}
