import type { AcpAuthorityDeps, AcpAuthorityOperation, AcpChannelBinding } from "./authority";
import { makeAcpAuthorizer, sameAcpPrincipal } from "./authority";
import { isLocalOperatorWebAuthMode } from "../auth/webAuthMode";
import { parseCookies } from "../http/cookies";
import { principalIdForHumanUserId } from "../store/repos/principals";
import { hashCredentialSecret } from "../identity/credentials";

export type AcpContextOwner = Readonly<{
  namespace: "human" | "bearer-family" | "local-store";
  id: string;
  project: string;
}>;
export interface AcpContextOwnerAuthority {
  owner: AcpContextOwner;
  binding: AcpChannelBinding;
}
export interface AcpContextOwnerDeps extends AcpAuthorityDeps {
  /** Trusted component lookup, not a request field or local-operator marker. */
  storeInstanceId(): Promise<string>;
}
export class AcpContextAuthorityError extends Error {
  constructor() { super("ACP context authority unavailable or denied"); this.name = "AcpContextAuthorityError"; }
}

/** Bounded identity metadata only; never include invalid values in diagnostics. */
export function requireContextText(value: unknown, max = 256): asserts value is string {
  if (typeof value !== "string" || !value || value.length > max || value.trim() !== value || /[\p{Cc}\p{Cf}\p{Cs}]/u.test(value)) {
    throw new AcpContextAuthorityError();
  }
}
export function requireStoreInstanceId(value: unknown): asserts value is string {
  if (typeof value !== "string" || !/^aci_[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/.test(value)) throw new AcpContextAuthorityError();
}
/** Validates and copies only the closed owner fields; this is not an access grant. */
export function copyContextOwner(value: AcpContextOwner): AcpContextOwner {
  if (!value || !["human", "bearer-family", "local-store"].includes(value.namespace)) throw new AcpContextAuthorityError();
  requireContextText(value.id); requireContextText(value.project, 128);
  if (value.namespace === "human" && !/^h_[a-f0-9]{24}$/.test(value.id)) throw new AcpContextAuthorityError();
  if (value.namespace === "bearer-family" && !/^bf_[A-Za-z0-9_-]+$/.test(value.id)) throw new AcpContextAuthorityError();
  if (value.namespace === "local-store") requireStoreInstanceId(value.id);
  return Object.freeze({ namespace: value.namespace, id: value.id, project: value.project });
}

/**
 * Private request-to-owner resolver. Existing ACP authorization still owns credential
 * precedence, strict rejection, Origin/CSRF, scopes and exact target ACL. No caller-
 * supplied owner or inferred minting-principal identity is accepted here.
 */
export function makeAcpContextOwnerResolver(deps: AcpContextOwnerDeps) {
  const authorize = makeAcpAuthorizer(deps);
  return async (request: Request, target: AcpChannelBinding, operation: AcpAuthorityOperation, signal?: AbortSignal): Promise<AcpContextOwnerAuthority> => {
    try {
      const initial = await authorize(request, target, operation, signal);
      const caller = initial.caller;
      let owner: AcpContextOwner;
      if (caller.credentialFacet === "human") {
        const cookie = parseCookies(request.headers.get("cookie")).get("nexus_human");
        if (!cookie) throw new AcpContextAuthorityError();
        const db = await deps.db();
        const rows = await db.execute({
          sql: `SELECT s.human_user_id, s.principal_id, s.project
                FROM gateway_credentials c
                JOIN gateway_human_session s ON s.cookie_token=c.credential_id
                JOIN gateway_human_user u ON u.human_user_id=s.human_user_id AND u.project=s.project
                JOIN gateway_principals p ON p.principal_id=s.principal_id AND p.kind='local.human' AND p.access='admin'
                JOIN gateway_principal_aliases a ON a.principal_id=p.principal_id AND a.alias='human:' || s.human_user_id
                WHERE c.secret_hash=? AND c.kind='human' AND c.revoked_at IS NULL AND (c.expires_at IS NULL OR c.expires_at>?)`,
          args: [hashCredentialSecret(cookie), (deps.now ?? Date.now)()],
        });
        const row = rows.rows[0];
        if (rows.rows.length !== 1 || !row || typeof row.human_user_id !== "string" || row.principal_id !== caller.principalId || row.project !== caller.project || principalIdForHumanUserId(row.human_user_id) !== row.principal_id) throw new AcpContextAuthorityError();
        owner = { namespace: "human", id: row.principal_id as string, project: caller.project };
      } else if (caller.credentialFacet === "machine" && caller.tokenId) {
        requireContextText(caller.tokenId);
        const db = await deps.db();
        const rows = await db.execute({ sql: `SELECT json_extract(metadata_json,'$.family_id') AS family_id,
                 json_extract(metadata_json,'$.actor_project') AS actor_project
          FROM gateway_credentials
          WHERE credential_id=? AND kind='bearer' AND revoked_at IS NULL AND expires_at>?
            AND json_extract(metadata_json, '$.rotated_at') IS NULL`, args: [caller.tokenId, (deps.now ?? Date.now)()] });
        const row = rows.rows[0];
        if (rows.rows.length !== 1 || !row || row.actor_project !== caller.project || typeof row.family_id !== "string") throw new AcpContextAuthorityError();
        owner = { namespace: "bearer-family", id: row.family_id, project: caller.project };
      } else if (caller.credentialFacet === "local" && isLocalOperatorWebAuthMode(deps.authMode)) {
        const instance = await deps.storeInstanceId(); requireStoreInstanceId(instance);
        owner = { namespace: "local-store", id: instance, project: caller.project };
      } else throw new AcpContextAuthorityError();
      // Recheck current login/token, scopes and target after the identity lookup.
      const current = await authorize(request, initial.binding, operation, signal);
      if (!sameAcpPrincipal(caller, current.caller)) throw new AcpContextAuthorityError();
      return Object.freeze({ owner: copyContextOwner(owner), binding: Object.freeze({ ...current.binding }) });
    } catch {
      signal?.throwIfAborted();
      throw new AcpContextAuthorityError();
    }
  };
}
