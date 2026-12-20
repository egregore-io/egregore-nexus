// Human session backend.
//
// `registerHuman` creates or verifies a web-console human account, enqueues a
// daemon-owned identity registration command (Kind::Human / Tier::Admin /
// the open-set `other` harness id),
// and persists a `gateway_human_session` row in the front door's own store
// (webconsole.db). The durable `gateway_human_user.client_key` is stable across browser
// sessions, so daemon registration resumes the same human identity instead of
// minting a new one on every login.
//
// `currentHuman` is the Principal resolver: given a cookie token it returns
// durable identity plus facet/tier/scope metadata. The gateway uses this for
// command-ingress caller attribution and policy.
//
// Dep-injection pattern (mirrors the conversation store): `genId` / `now` are
// injected via `deps` so unit tests can be fully deterministic without spying
// on globals.
import type { Client } from "@libsql/client";
import { randomBytes, scrypt as scryptCb, timingSafeEqual } from "node:crypto";
import {
  Tier,
  Kind,
  Locality,
  type HarnessId,
  type RegisterResponse,
} from "@shared/types";
import type { CommandIntentSender, GatewayCallerIdentity } from "@server/api/http";
import { humanPrincipalAttributes } from "@server/auth/principal";
import {
  HUMAN_SESSION_TTL_MS,
  mintCredential,
  revokeCredential,
  touchCredential,
  verifyCredential,
} from "@server/identity/credentials";
import { COMMAND_KINDS } from "@server/command/ingress";
import {
  humanUserIdForClientKey,
  principalIdForHumanUserId,
} from "@server/store/repos/principals";

async function bindGatewayHumanPrincipal(
  db: Client,
  humanUserId: string,
  createdAt: number,
): Promise<{ principalId: string; kind: string; access: string }> {
  const principalId = principalIdForHumanUserId(humanUserId);
  const alias = `human:${humanUserId}`;
  await db.batch(
    [
      {
        sql: `INSERT INTO gateway_principals
                (principal_id, kind, access, created_at)
              VALUES (?, 'local.human', 'admin', ?)
              ON CONFLICT(principal_id) DO NOTHING`,
        args: [principalId, createdAt],
      },
      {
        sql: `INSERT INTO gateway_principal_aliases (principal_id, alias)
              VALUES (?, ?)
              ON CONFLICT(alias) DO NOTHING`,
        args: [principalId, alias],
      },
    ],
    "write",
  );
  const res = await db.execute({
    sql: `SELECT p.principal_id, p.kind, p.access
          FROM gateway_principal_aliases AS a
          JOIN gateway_principals AS p ON p.principal_id = a.principal_id
          WHERE a.alias = ? LIMIT 1`,
    args: [alias],
  });
  const row = res.rows[0];
  if (!row || String(row.principal_id) !== principalId) {
    throw new Error(`human principal binding conflict for ${humanUserId}`);
  }
  const kind = String(row.kind);
  const access = String(row.access);
  if (kind !== "local.human" || access !== "admin") {
    throw new Error(`principal ${principalId} shape mismatch (${kind}/${access})`);
  }
  return { principalId, kind, access };
}

const SCRYPT_N = 16_384;
const SCRYPT_R = 8;
const SCRYPT_P = 1;
const PASSWORD_KEY_BYTES = 32;
const HUMAN_HARNESS = "other" satisfies HarnessId;
const DUMMY_PASSWORD_HASH =
  "scrypt$16384$8$1$00000000000000000000000000000000$abfdd81bf7129c0eb2d1a12469d84d24639044a94ce15e6b8fa230aaed3949ea";

function normalizeName(name: string): string {
  return name.trim().toLowerCase();
}

function scryptPassword(
  password: string,
  salt: string,
  opts: { n?: number; r?: number; p?: number } = {},
): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    scryptCb(
      password,
      salt,
      PASSWORD_KEY_BYTES,
      {
        N: opts.n ?? SCRYPT_N,
        r: opts.r ?? SCRYPT_R,
        p: opts.p ?? SCRYPT_P,
      },
      (err, derivedKey) => {
        if (err) reject(err);
        else resolve(derivedKey);
      },
    );
  });
}

async function hashPassword(password: string): Promise<string> {
  const salt = randomBytes(16).toString("hex");
  const derived = await scryptPassword(password, salt);
  return `scrypt$${SCRYPT_N}$${SCRYPT_R}$${SCRYPT_P}$${salt}$${derived.toString("hex")}`;
}

async function verifyPassword(password: string, encoded: string): Promise<boolean> {
  const parts = encoded.split("$");
  if (parts.length !== 6 || parts[0] !== "scrypt") return false;

  const [, nRaw, rRaw, pRaw, salt, hashHex] = parts;
  const n = Number(nRaw);
  const r = Number(rRaw);
  const p = Number(pRaw);
  if (!Number.isFinite(n) || !Number.isFinite(r) || !Number.isFinite(p)) {
    return false;
  }

  const expected = Buffer.from(hashHex ?? "", "hex");
  if (expected.length === 0) return false;
  const actual = await scryptPassword(password, salt ?? "", { n, r, p });
  return actual.length === expected.length && timingSafeEqual(actual, expected);
}

export class HumanAuthError extends Error {
  readonly status: number;
  readonly code?: string;
  constructor(
    message = "invalid name or password",
    options: { status?: number; code?: string } = {},
  ) {
    super(message);
    this.name = "HumanAuthError";
    this.status = options.status ?? 401;
    this.code = options.code;
  }
}

// ── Deps ─────────────────────────────────────────────────────────────────────

export interface HumanDeps {
  /** The front-door's writable libSQL client (webconsole.db). */
  db: Client;
  /** Store-backed command sender for daemon-owned identity registration. */
  commands: CommandIntentSender;
  /**
   * Random id generator — called once per new account for `clientKey`. The login cookie is a
   * random credential minted by the credentials module, not from this.
   */
  genId: () => string;
  /** Epoch-ms clock.  Inject in tests to avoid non-determinism. */
  now: () => number;
  /** Whether an unknown `name` may create a new human account. Defaults to `true`. */
  allowSignup?: boolean;
  /** Session creation locality (`"local"` only for direct loopback without proxy headers). */
  sessionLocality?: "local" | "remote";
  /**
   * Server-only flag set ONLY after verifying a daemon-issued `X-Nexus-Operator-Token` on
   * direct loopback. Allows passwordless session re-bootstrap for an existing local human user
   * without storing an empty password or weakening remote password verification.
   */
  verifiedLocalOperator?: boolean;
}

/** Deps for read-only `currentHuman` (no RPC needed). */
export interface ReadHumanDeps {
  db: Client;
  /** Epoch-ms clock for expiry checks; defaults to `Date.now`. */
  now?: () => number;
}

// ── Types ────────────────────────────────────────────────────────────────────

export interface RegisterHumanInput {
  /** The display name the operator chose (must be unique on the daemon). */
  name: string;
  /** Password for the stable web-console human account. */
  password: string;
  /** Optional project; defaults to `"default"`. */
  project?: string;
}

export interface RegisterHumanResult {
  /** Opaque `human` credential token to set as an HTTP-only cookie (only its hash is stored). */
  cookieToken: string;
  name: string;
  project: string;
  /** The daemon-assigned session id. */
  sessionId: string;
  /** Immutable Gateway human account id. */
  humanUserId: string;
  /** Immutable Gateway principal id. */
  principalId: string;
}

export interface HumanIdentity extends GatewayCallerIdentity {
  id: string;
  /** The daemon session id — carried so the gateway can resume the session. */
  sessionId: string;
  /** Stable daemon client key for this human account; carried onto command-intent caller metadata. */
  clientKey: string;
  /** Immutable Gateway human account id. */
  humanUserId: string;
  /** Immutable local-human principal id. */
  principalId: string;
  /** Whether this session was created over direct loopback without proxy headers. */
  sessionLocality: "local" | "remote";
}

// ── registerHuman ────────────────────────────────────────────────────────────

/**
 * Register the web-console operator with the daemon as a Human and persist a
 * login session row.  Idempotent on `clientKey`: re-registering the same human
 * (same `clientKey`) is safe — the daemon reuses the existing session.
 */
export async function registerHuman(
  input: RegisterHumanInput,
  deps: HumanDeps,
): Promise<RegisterHumanResult> {
  const { db, commands, genId, now } = deps;
  const allowSignup = deps.allowSignup ?? true;
  const sessionLocality: "local" | "remote" =
    deps.sessionLocality === "local" ? "local" : "remote";
  const name = input.name.trim();
  const nameKey = normalizeName(name);
  if (!nameKey) throw new Error("name is required");
  if (!input.password) throw new HumanAuthError();

  const existing = await db.execute({
    sql: `SELECT name, password_hash, client_key, project, daemon_session_id, human_user_id
          FROM gateway_human_user
          WHERE name_key = ?
          LIMIT 1`,
    args: [nameKey],
  });

  let displayName = name;
  let project = input.project ?? "default";
  let clientKey: string;
  let previousSessionId: string | null = null;
  let newUserPasswordHash: string | null = null;
  let humanUserId: string;

  const existingUser = existing.rows[0];
  if (existingUser) {
    const skipPassword = deps.verifiedLocalOperator === true && deps.sessionLocality === "local";
    const ok = skipPassword || (await verifyPassword(input.password, String(existingUser.password_hash)));
    if (!ok) {
      if (!allowSignup) {
        throw new HumanAuthError(
          "invalid name or password; remote signup is disabled",
          { status: 403, code: "signup_disabled" },
        );
      }
      throw new HumanAuthError();
    }
    displayName = String(existingUser.name);
    project = String(existingUser.project);
    clientKey = String(existingUser.client_key);
    previousSessionId =
      existingUser.daemon_session_id == null
        ? null
        : String(existingUser.daemon_session_id);
    humanUserId = String(existingUser.human_user_id ?? "");
    if (!humanUserId) {
      throw new Error(`registerHuman: existing account ${nameKey} has no immutable human id`);
    }
  } else {
    if (!allowSignup) {
      // Run the same scrypt path so unknown-name rejections are timing-indistinguishable
      // from wrong-password rejections when remote signup is disabled.
      await verifyPassword(input.password, DUMMY_PASSWORD_HASH);
      throw new HumanAuthError(
        "invalid name or password; remote signup is disabled",
        { status: 403, code: "signup_disabled" },
      );
    }
    clientKey = genId();
    humanUserId = humanUserIdForClientKey(clientKey);
    newUserPasswordHash = await hashPassword(input.password);
  }

  const principalId = principalIdForHumanUserId(humanUserId);

  // The browser-login cookie is minted below as a `human` credential (only its hash is stored);
  // the daemon client key stays stable across logins.

  // Register with the daemon as a human operator through command ingress. The
  // daemon worker remains the identity gatekeeper; the gateway only enqueues.
  const response = await commands.submit<RegisterResponse>(
    COMMAND_KINDS.identityRegister,
    {
      name: displayName,
      harness: HUMAN_HARNESS,
      harnessSessionId: `hs_${clientKey}`,
      project,
      clientKey,
      tier: Tier.Admin,
      kind: Kind.Human,
      locality: Locality.Local,
      access: "admin",
    },
    {
      name: displayName,
      project,
      kind: Kind.Human,
      locality: Locality.Local,
      access: "admin",
      principalId,
      tier: Tier.Admin,
      credentialFacet: "human",
      scopes: humanPrincipalAttributes().scopes,
      sessionId: previousSessionId ?? undefined,
      runtimeId: previousSessionId ?? undefined,
      clientKey,
    },
  );

  // A successful register always returns the bound session id; a missing one means the
  // registration did not actually bind, so fail loudly rather than persist an empty row.
  const rawSessionId =
    typeof response === "object" && response !== null && "sessionId" in response
      ? (response as { sessionId: unknown }).sessionId
      : undefined;
  const sessionId = typeof rawSessionId === "string" ? rawSessionId : "";
  if (!sessionId) {
    throw new Error(
      `registerHuman: daemon register returned no sessionId for "${displayName}" — registration did not bind`,
    );
  }

  const at = now();
  const principal = await bindGatewayHumanPrincipal(db, humanUserId, at);
  if (principal.principalId !== principalId) {
    throw new Error(`registerHuman: principal binding changed for ${humanUserId}`);
  }

  if (newUserPasswordHash) {
    await db.execute({
      sql: `INSERT INTO gateway_human_user
              (name_key, name, password_hash, client_key, project, daemon_session_id,
               created_at, updated_at, human_user_id)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      args: [
        nameKey,
        displayName,
        newUserPasswordHash,
        clientKey,
        project,
        sessionId || previousSessionId,
        at,
        at,
        humanUserId,
      ],
    });
  } else {
    await db.execute({
      sql: `UPDATE gateway_human_user
            SET daemon_session_id = ?, updated_at = ?
            WHERE human_user_id = ?`,
      args: [sessionId, at, humanUserId],
    });
  }

  // Persist the session: one `human` credential (hashed, expiring, revocable) plus the
  // gateway_human_session row that carries the daemon session binding. The row is keyed by the credential
  // id; neither the cookie nor the client key is stored in it.
  const minted = await mintCredential(db, {
    kind: "human",
    principalId: principal.principalId,
    ttlMs: HUMAN_SESSION_TTL_MS,
    now: at,
    metadata: { human_user_id: humanUserId },
  });
  const cookieToken = minted.token;
  const credentialId = minted.credential.credentialId;
  try {
    await db.execute({
      sql: `INSERT INTO gateway_human_session
              (cookie_token, name, client_key, project, daemon_session_id, created_at,
               human_user_id, principal_id, session_locality)
            VALUES (?, ?, '', ?, ?, ?, ?, ?, ?)`,
      args: [
        credentialId,
        displayName,
        project,
        sessionId,
        at,
        humanUserId,
        principal.principalId,
        sessionLocality,
      ],
    });
  } catch (err) {
    if (!isMissingSessionLocalityColumnError(err)) throw err;
    await db.execute({
      sql: `INSERT INTO gateway_human_session
              (cookie_token, name, client_key, project, daemon_session_id, created_at,
               human_user_id, principal_id)
            VALUES (?, ?, '', ?, ?, ?, ?, ?)`,
      args: [
        credentialId,
        displayName,
        project,
        sessionId,
        at,
        humanUserId,
        principal.principalId,
      ],
    });
  }

  return {
    cookieToken,
    name: displayName,
    project,
    sessionId: sessionId || previousSessionId || "",
    humanUserId,
    principalId: principal.principalId,
  };
}

// ── currentHuman ─────────────────────────────────────────────────────────────

/**
 * Resolve a cookie token to the persisted human identity, or `null` if the
 * token is unknown / expired.  This is the `getCaller` source — wire it into
 * the daemon client for per-request attribution.
 */
export async function currentHuman(
  cookieToken: string,
  deps: ReadHumanDeps,
): Promise<HumanIdentity | null> {
  const { db } = deps;
  const now = (deps.now ?? Date.now)();
  const credential = await verifyCredential(db, cookieToken, { now, kind: "human" });
  if (!credential) return null;
  let res;
  let hasSessionLocality = true;
  try {
    res = await db.execute({
      sql: `SELECT s.name, s.project, s.daemon_session_id, u.client_key,
                   s.human_user_id, s.principal_id, s.session_locality
            FROM gateway_human_session AS s
            JOIN gateway_human_user AS u ON u.human_user_id = s.human_user_id
            WHERE s.cookie_token = ?
            LIMIT 1`,
      args: [credential.credentialId],
    });
  } catch (err) {
    if (!isMissingSessionLocalityColumnError(err)) throw err;
    hasSessionLocality = false;
    res = await db.execute({
      sql: `SELECT s.name, s.project, s.daemon_session_id, u.client_key,
                   s.human_user_id, s.principal_id
            FROM gateway_human_session AS s
            JOIN gateway_human_user AS u ON u.human_user_id = s.human_user_id
            WHERE s.cookie_token = ?
            LIMIT 1`,
      args: [credential.credentialId],
    });
  }

  const row = res.rows[0];
  if (!row) return null;
  await touchCredential(db, credential.credentialId, now).catch(() => undefined);

  const sessionLocality =
    hasSessionLocality && row.session_locality === "local" ? "local" : "remote";

  return {
    id: String(row.principal_id),
    name: String(row.name),
    project: String(row.project),
    ...humanPrincipalAttributes(),
    sessionLocality,
    sessionId: String(row.daemon_session_id),
    clientKey: String(row.client_key),
    humanUserId: String(row.human_user_id),
    principalId: String(row.principal_id),
  };
}

/** Logout: the cookie stops verifying immediately. Returns whether a live session was revoked. */
export async function revokeHumanSession(
  cookieToken: string,
  deps: ReadHumanDeps,
): Promise<boolean> {
  const now = (deps.now ?? Date.now)();
  const credential = await verifyCredential(deps.db, cookieToken, { now, kind: "human" });
  if (!credential) return false;
  return revokeCredential(deps.db, credential.credentialId, now);
}

function isMissingSessionLocalityColumnError(err: unknown): boolean {
  const msg = err instanceof Error ? err.message : String(err);
  return /no such column/i.test(msg) && /session_locality/i.test(msg);
}
