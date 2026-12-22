// The one Gateway credential type (T-1234).
//
// Every secret the Gateway accepts from a client (REST bearer, refresh token, web-login cookie,
// device session, SDK script credential) is one row in `credentials`. Only the sha256 of the
// secret is stored; the token itself is returned once from `mintCredential` and never again.
// There is one verifier (`verifyCredential`): unknown, revoked and expired all answer null.
//
// Wire prefixes: `nx_<kind>_<random>`, except the three kinds that shipped before this table keep
// the prefix clients already hold (`nx_at` bearer, `nx_rt` refresh, `nx_dev` device), because Lens
// and the SDK recognise them. Verification is by hash alone, so a token minted before the table
// existed verifies once `migrateLegacyCredentials` has copied its row in.
import { createHash, randomBytes } from "node:crypto";

import type { Client } from "@libsql/client";

export type CredentialKind = "bearer" | "refresh" | "human" | "device" | "script";

export const CREDENTIAL_KINDS: readonly CredentialKind[] = [
  "bearer",
  "refresh",
  "human",
  "device",
  "script",
];

/** Web-login cookie lifetime. Human cookies used to live forever; 30 days, re-login after. */
export const HUMAN_SESSION_TTL_MS = 30 * 24 * 60 * 60_000;

const TOKEN_PREFIX: Record<CredentialKind, string> = {
  bearer: "nx_at",
  refresh: "nx_rt",
  human: "nx_human",
  device: "nx_dev",
  script: "nx_script",
};

export const CREDENTIALS_SCHEMA: string[] = [
  `CREATE TABLE IF NOT EXISTS gateway_credentials (
    credential_id TEXT PRIMARY KEY,
    principal_id TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('bearer', 'refresh', 'human', 'device', 'script')),
    secret_hash TEXT NOT NULL UNIQUE,
    scopes_json TEXT NOT NULL DEFAULT '[]',
    expires_at INTEGER,
    revoked_at INTEGER,
    created_at INTEGER NOT NULL,
    last_used_at INTEGER,
    metadata_json TEXT NOT NULL DEFAULT '{}'
  )`,
  `CREATE INDEX IF NOT EXISTS idx_gateway_credentials_principal ON gateway_credentials(principal_id, kind)`,
];

/** Anything with `execute`: a Client or an open transaction. */
export type CredentialDb = Pick<Client, "execute">;

export interface CredentialRow {
  credentialId: string;
  principalId: string;
  kind: CredentialKind;
  secretHash: string;
  scopes: string[];
  expiresAt: number | null;
  revokedAt: number | null;
  createdAt: number;
  lastUsedAt: number | null;
  metadata: Record<string, unknown>;
}

export interface MintCredentialInput {
  kind: CredentialKind;
  principalId: string;
  scopes?: readonly string[];
  /** Lifetime in ms from `now`; omit for a credential that does not expire. */
  ttlMs?: number;
  now: number;
  credentialId?: string;
  metadata?: Record<string, unknown>;
  /** Test/legacy seam: a caller-chosen token (the hash is still all that is stored). */
  token?: string;
}

export interface MintedCredential {
  token: string;
  credential: CredentialRow;
}

export function hashCredentialSecret(token: string): string {
  return createHash("sha256").update(token).digest("hex");
}

export function newCredentialToken(kind: CredentialKind): string {
  return `${TOKEN_PREFIX[kind]}_${randomBytes(32).toString("base64url")}`;
}

export async function mintCredential(
  db: CredentialDb,
  input: MintCredentialInput,
): Promise<MintedCredential> {
  const token = input.token ?? newCredentialToken(input.kind);
  const credentialId = input.credentialId ?? `cr_${randomBytes(12).toString("base64url")}`;
  const scopes = [...(input.scopes ?? [])];
  const expiresAt =
    typeof input.ttlMs === "number" && Number.isFinite(input.ttlMs) && input.ttlMs > 0
      ? input.now + input.ttlMs
      : null;
  const metadata = input.metadata ?? {};
  const secretHash = hashCredentialSecret(token);
  await db.execute({
    sql: `INSERT INTO gateway_credentials
            (credential_id, principal_id, kind, secret_hash, scopes_json, expires_at,
             revoked_at, created_at, last_used_at, metadata_json)
          VALUES (?, ?, ?, ?, ?, ?, NULL, ?, NULL, ?)`,
    args: [
      credentialId,
      input.principalId,
      input.kind,
      secretHash,
      JSON.stringify(scopes),
      expiresAt,
      input.now,
      JSON.stringify(metadata),
    ],
  });
  return {
    token,
    credential: {
      credentialId,
      principalId: input.principalId,
      kind: input.kind,
      secretHash,
      scopes,
      expiresAt,
      revokedAt: null,
      createdAt: input.now,
      lastUsedAt: null,
      metadata,
    },
  };
}

/** The row for a token whatever its state (revoked and expired included), or null if unknown. */
export async function lookupCredential(
  db: CredentialDb,
  token: string,
): Promise<CredentialRow | null> {
  if (!token) return null;
  const res = await db.execute({
    sql: `SELECT credential_id, principal_id, kind, secret_hash, scopes_json, expires_at,
                 revoked_at, created_at, last_used_at, metadata_json
          FROM gateway_credentials WHERE secret_hash = ? LIMIT 1`,
    args: [hashCredentialSecret(token)],
  });
  const row = res.rows[0];
  return row ? toRow(row) : null;
}

export function credentialIsLive(row: CredentialRow, now: number): boolean {
  return row.revokedAt == null && (row.expiresAt == null || row.expiresAt > now);
}

/** The one verifier: the live row for this token, or null (unknown, revoked, expired, wrong kind). */
export async function verifyCredential(
  db: CredentialDb,
  token: string,
  opts: { now: number; kind?: CredentialKind },
): Promise<CredentialRow | null> {
  const row = await lookupCredential(db, token);
  if (!row) return null;
  if (opts.kind && row.kind !== opts.kind) return null;
  return credentialIsLive(row, opts.now) ? row : null;
}

export async function revokeCredential(
  db: CredentialDb,
  credentialId: string,
  now: number,
): Promise<boolean> {
  const res = await db.execute({
    sql: "UPDATE gateway_credentials SET revoked_at = COALESCE(revoked_at, ?) WHERE credential_id = ?",
    args: [now, credentialId],
  });
  credentialTouchCache.get(db)?.delete(credentialId);
  return Number(res.rowsAffected) > 0;
}

/** Revoke every bearer/refresh credential minted in one refresh family. */
export async function revokeCredentialFamily(
  db: CredentialDb,
  familyId: string,
  now: number,
): Promise<void> {
  await db.execute({
    sql: `UPDATE gateway_credentials SET revoked_at = COALESCE(revoked_at, ?)
          WHERE kind IN ('bearer', 'refresh')
            AND json_extract(metadata_json, '$.family_id') = ?`,
    args: [now, familyId],
  });
}

export const TOUCH_CREDENTIAL_THROTTLE_MS = 60_000;
const TOUCH_CREDENTIAL_MAX_ENTRIES = 2048;

/**
 * Per-DB bounded in-memory throttle for bookkeeping `last_used_at` writes.
 * Revocation and credential lookup never read `last_used_at` (they check `revoked_at` and
 * `expires_at` directly), so skipping redundant `last_used_at` updates within 60s preserves
 * auth and revocation semantics identically while eliminating per-HTTP-request writes.
 */
const credentialTouchCache = new WeakMap<CredentialDb, Map<string, number>>();

function getTouchCache(db: CredentialDb): Map<string, number> {
  let map = credentialTouchCache.get(db);
  if (!map) {
    map = new Map<string, number>();
    credentialTouchCache.set(db, map);
  }
  return map;
}

function recordTouch(db: CredentialDb, credentialId: string, now: number): void {
  const map = getTouchCache(db);
  if (!map.has(credentialId) && map.size >= TOUCH_CREDENTIAL_MAX_ENTRIES) {
    const oldest = map.keys().next().value;
    if (oldest !== undefined) map.delete(oldest);
  }
  map.set(credentialId, now);
}

export async function touchCredential(
  db: CredentialDb,
  credentialId: string,
  now: number,
  expiresAt?: number,
): Promise<void> {
  const lastTouchedAt = credentialTouchCache.get(db)?.get(credentialId);
  if (
    lastTouchedAt !== undefined &&
    now >= lastTouchedAt &&
    now - lastTouchedAt < TOUCH_CREDENTIAL_THROTTLE_MS
  ) {
    return;
  }
  if (typeof expiresAt === "number" && Number.isFinite(expiresAt)) {
    await db.execute({
      sql: `UPDATE gateway_credentials
            SET last_used_at = ?,
                expires_at = CASE
                  WHEN expires_at IS NULL THEN NULL
                  WHEN expires_at < ? THEN ?
                  ELSE expires_at
                END
            WHERE credential_id = ?`,
      args: [now, expiresAt, expiresAt, credentialId],
    });
    recordTouch(db, credentialId, now);
    return;
  }
  await db.execute({
    sql: "UPDATE gateway_credentials SET last_used_at = ? WHERE credential_id = ?",
    args: [now, credentialId],
  });
  recordTouch(db, credentialId, now);
}

function toRow(row: Record<string, unknown>): CredentialRow {
  return {
    credentialId: String(row.credential_id),
    principalId: String(row.principal_id),
    kind: String(row.kind) as CredentialKind,
    secretHash: String(row.secret_hash),
    scopes: parseStringArray(row.scopes_json),
    expiresAt: row.expires_at == null ? null : Number(row.expires_at),
    revokedAt: row.revoked_at == null ? null : Number(row.revoked_at),
    createdAt: Number(row.created_at),
    lastUsedAt: row.last_used_at == null ? null : Number(row.last_used_at),
    metadata: parseObject(row.metadata_json),
  };
}

function parseStringArray(raw: unknown): string[] {
  try {
    const parsed = JSON.parse(String(raw ?? "[]")) as unknown;
    return Array.isArray(parsed) ? parsed.filter((s): s is string => typeof s === "string") : [];
  } catch {
    return [];
  }
}

function parseObject(raw: unknown): Record<string, unknown> {
  try {
    const parsed = JSON.parse(String(raw ?? "{}")) as unknown;
    return parsed && typeof parsed === "object" && !Array.isArray(parsed)
      ? (parsed as Record<string, unknown>)
      : {};
  } catch {
    return {};
  }
}

// ── Migration of pre-credentials rows ────────────────────────────────────────

async function tableHas(db: CredentialDb, table: string): Promise<boolean> {
  const res = await db.execute({
    sql: "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ? LIMIT 1",
    args: [table],
  });
  return res.rows.length > 0;
}

/**
 * Copy every pre-credentials row into `credentials`, idempotently. Bearer and device rows already
 * hold sha256 hashes, so those are copied as-is and keep verifying. Human cookie tokens were stored
 * in plaintext as the primary key: they are hashed here and the stored value is replaced by the
 * non-secret credential id, so the old cookie keeps working (the browser still sends the same
 * string) while the plaintext is gone. Legacy human cookies get `HUMAN_SESSION_TTL_MS` from now.
 * Runs inside `migrateGatewayStore`; fixtures that write legacy rows may call it directly.
 */
export async function migrateLegacyCredentials(
  db: CredentialDb,
  now: number = Date.now(),
): Promise<void> {
  if (await tableHas(db, "gateway_rest_bearer_token")) {
    await db.execute({
      sql: `INSERT OR IGNORE INTO gateway_credentials
              (credential_id, principal_id, kind, secret_hash, scopes_json, expires_at,
               revoked_at, created_at, last_used_at, metadata_json)
            SELECT token_id,
                   'bearer:' || token_id,
                   'bearer',
                   access_hash,
                   scopes_json,
                   expires_at,
                   revoked_at,
                   created_at,
                   last_used_at,
                   json_object(
                     'token_id', token_id,
                     'family_id', family_id,
                     'actor_name', actor_name,
                     'actor_project', actor_project,
                     'actor_kind', actor_kind,
                     'actor_tier', actor_tier,
                     'actor_session_id', actor_session_id,
                     'actor_agent_id', actor_agent_id,
                     'actor_runtime_id', actor_runtime_id,
                     'actor_client_key', actor_client_key,
                     'refresh_expires_at', refresh_expires_at
                   )
            FROM gateway_rest_bearer_token`,
      args: [],
    });
    await db.execute({
      sql: `INSERT OR IGNORE INTO gateway_credentials
              (credential_id, principal_id, kind, secret_hash, scopes_json, expires_at,
               revoked_at, created_at, last_used_at, metadata_json)
            SELECT token_id || '_r',
                   'bearer:' || token_id,
                   'refresh',
                   refresh_hash,
                   scopes_json,
                   refresh_expires_at,
                   revoked_at,
                   created_at,
                   last_used_at,
                   json_object('token_id', token_id, 'family_id', family_id)
            FROM gateway_rest_bearer_token`,
      args: [],
    });
    await db.execute({ sql: "DELETE FROM gateway_rest_bearer_token", args: [] });
  }

  if (await tableHas(db, "gateway_device_sessions")) {
    await db.execute({
      sql: `INSERT OR IGNORE INTO gateway_credentials
              (credential_id, principal_id, kind, secret_hash, scopes_json, expires_at,
               revoked_at, created_at, last_used_at, metadata_json)
            SELECT session_id, device_id, 'device', token_hash, '[]', expires_at, revoked_at,
                   created_at, last_seen_at, json_object('device_id', device_id)
            FROM gateway_device_sessions`,
      args: [],
    });
  }

  if (await tableHas(db, "gateway_human_session")) {
    const legacy = await db.execute({
      sql: `SELECT cookie_token, human_user_id, principal_id, created_at
            FROM gateway_human_session
            WHERE cookie_token NOT IN (SELECT credential_id FROM gateway_credentials WHERE kind = 'human')`,
      args: [],
    });
    for (const row of legacy.rows) {
      const cookie = String(row.cookie_token);
      const credentialId = `hc_${randomBytes(12).toString("base64url")}`;
      const principalId = row.principal_id == null ? "" : String(row.principal_id);
      await db.execute({
        sql: `INSERT OR IGNORE INTO gateway_credentials
                (credential_id, principal_id, kind, secret_hash, scopes_json, expires_at,
                 revoked_at, created_at, last_used_at, metadata_json)
              VALUES (?, ?, 'human', ?, '[]', ?, NULL, ?, NULL, ?)`,
        args: [
          credentialId,
          principalId,
          hashCredentialSecret(cookie),
          now + HUMAN_SESSION_TTL_MS,
          Number(row.created_at ?? now),
          JSON.stringify({ human_user_id: row.human_user_id == null ? null : String(row.human_user_id) }),
        ],
      });
      await db.execute({
        sql: "UPDATE gateway_human_session SET cookie_token = ?, client_key = '' WHERE cookie_token = ?",
        args: [credentialId, cookie],
      });
    }
    // Rows scrubbed earlier by a previous run keep their (empty) client key; anything left over
    // from a half-finished run is cleared here.
    await db.execute({
      sql: "UPDATE gateway_human_session SET client_key = '' WHERE client_key <> ''",
      args: [],
    });
  }
}

/**
 * Legacy compatibility export kept for `store/migrations.ts` until final `store/` retirement.
 * T-1868: device session revocation now revokes `gateway_credentials` atomically in the same
 * write transaction/batch (`devices/store.ts` & `devices/replication.ts`) with zero SQLite triggers.
 */
export const DEVICE_SESSION_REVOKE_TRIGGER = "SELECT 1";
