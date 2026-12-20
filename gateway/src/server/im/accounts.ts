import { randomBytes } from "node:crypto";

import type { Row } from "@libsql/client";

import { optionalText, requiredText, type SqlExecutor } from "./db";
import { assertNoInlineSecretsInConfig } from "./runtimeCredentials";

export type ImAccountMode = "personal" | "relay";

/** One agent's own IM sign-in on one provider and workspace (design 2.1). */
export interface ImAccount {
  accountId: string;
  adapter: string;
  provider: string;
  workspace: string;
  agentId: string;
  agentName: string;
  mode: ImAccountMode;
  imUserId?: string;
  /** SecretStore key holding the session; the DB never holds the credential itself. */
  secretKey: string;
  config: Record<string, unknown>;
  enabled: boolean;
  enabledAt?: number;
  state: string;
  stateReason?: string;
  createdAt: number;
  updatedAt: number;
}

export interface CreateImAccountInput {
  accountId?: string;
  adapter: string;
  provider: string;
  workspace?: string;
  agentId: string;
  agentName: string;
  mode?: ImAccountMode;
  imUserId?: string;
  config?: Record<string, unknown>;
}

export function imAccountSecretKey(accountId: string): string {
  return `im/${accountId}/session`;
}

export async function createImAccount(
  db: SqlExecutor,
  input: CreateImAccountInput,
  now = Date.now(),
): Promise<ImAccount> {
  const accountId = input.accountId?.trim() || `ima_${randomBytes(12).toString("hex")}`;
  if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/.test(accountId)) throw new Error("invalid IM account id");
  const mode = input.mode ?? "personal";
  const provider = requiredText(input.provider, "provider");
  const workspace = input.workspace?.trim() ?? "";
  if (mode !== "personal" && mode !== "relay") throw new Error(`unsupported IM account mode ${String(mode)}`);
  const config = input.config ?? {};
  assertNoInlineSecretsInConfig(config);
  // One statement: the provider-exclusivity check is part of the write (R3), so concurrent
  // creates and pins cannot both commit different workspaces.
  const inserted = await db.execute({
    sql: `INSERT INTO gateway_im_accounts
            (account_id, adapter, provider, workspace, agent_id, agent_name, mode, im_user_id,
             secret_key, config_json, enabled, enabled_at, state, state_reason, created_at, updated_at)
          SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, NULL, 'stopped', NULL, ?, ?
          WHERE ? = '' OR NOT EXISTS (
            SELECT 1 FROM gateway_im_accounts o WHERE o.provider = ? AND o.workspace != '' AND o.workspace != ?)`,
    args: [
      accountId,
      requiredText(input.adapter, "adapter"),
      provider,
      workspace,
      requiredText(input.agentId, "agentId"),
      requiredText(input.agentName, "agentName"),
      mode,
      input.imUserId?.trim() || null,
      imAccountSecretKey(accountId),
      JSON.stringify(input.config ?? {}),
      now,
      now,
      workspace,
      provider,
      workspace,
    ],
  });
  if (inserted.rowsAffected === 0) {
    throw new Error(`provider ${provider} already serves another workspace; one workspace per provider`);
  }
  const created = await getImAccount(db, accountId);
  if (!created) throw new Error(`failed to create IM account ${accountId}`);
  return created;
}

export async function getImAccount(db: SqlExecutor, accountId: string): Promise<ImAccount | undefined> {
  const rows = await db.execute({
    sql: "SELECT * FROM gateway_im_accounts WHERE account_id = ? LIMIT 1",
    args: [accountId],
  });
  return rows.rows[0] ? mapAccount(rows.rows[0]) : undefined;
}

export async function listImAccounts(
  db: SqlExecutor,
  filter: { provider?: string } = {},
): Promise<ImAccount[]> {
  const rows = filter.provider
    ? await db.execute({
      sql: "SELECT * FROM gateway_im_accounts WHERE provider = ? ORDER BY account_id",
      args: [filter.provider],
    })
    : await db.execute("SELECT * FROM gateway_im_accounts ORDER BY account_id");
  return rows.rows.map(mapAccount);
}

export async function hasImAccounts(db: SqlExecutor, provider: string): Promise<boolean> {
  const rows = await db.execute({
    sql: "SELECT 1 FROM gateway_im_accounts WHERE provider = ? LIMIT 1",
    args: [provider],
  });
  return rows.rows.length > 0;
}

/** Enabling stamps `enabled_at`: inbound traffic sent before it is not replayed (design 2.5). */
export async function setImAccountEnabled(
  db: SqlExecutor,
  accountId: string,
  enabled: boolean,
  now = Date.now(),
): Promise<boolean> {
  const result = await db.execute({
    sql: `UPDATE gateway_im_accounts
          SET enabled = ?, enabled_at = CASE WHEN ? = 1 THEN ? ELSE enabled_at END, updated_at = ?
          WHERE account_id = ?`,
    args: [enabled ? 1 : 0, enabled ? 1 : 0, now, now, accountId],
  });
  return result.rowsAffected > 0;
}

/** Health state only; `reason` is a short code such as `keyring_locked`, never a secret. */
export async function setImAccountState(
  db: SqlExecutor,
  accountId: string,
  state: string,
  reason?: string,
  now = Date.now(),
): Promise<boolean> {
  const result = await db.execute({
    sql: "UPDATE gateway_im_accounts SET state = ?, state_reason = ?, updated_at = ? WHERE account_id = ?",
    args: [requiredText(state, "state"), reason ?? null, now, accountId],
  });
  return result.rowsAffected > 0;
}

export async function setImAccountUser(
  db: SqlExecutor,
  accountId: string,
  imUserId: string,
  now = Date.now(),
): Promise<boolean> {
  const result = await db.execute({
    sql: "UPDATE gateway_im_accounts SET im_user_id = ?, updated_at = ? WHERE account_id = ?",
    args: [requiredText(imUserId, "imUserId"), now, accountId],
  });
  return result.rowsAffected > 0;
}

export async function deleteImAccount(db: SqlExecutor, accountId: string): Promise<boolean> {
  const result = await db.execute({ sql: "DELETE FROM gateway_im_accounts WHERE account_id = ?", args: [accountId] });
  return result.rowsAffected > 0;
}

/** The local account (any agent's) that IS this IM user: its traffic is already on Nexus. */
export async function accountForImUser(
  db: SqlExecutor,
  provider: string,
  imUserId: string,
): Promise<ImAccount | undefined> {
  const rows = await db.execute({
    sql: `SELECT * FROM gateway_im_accounts WHERE provider = ? AND im_user_id = ?
          ORDER BY account_id LIMIT 1`,
    args: [provider, imUserId],
  });
  return rows.rows[0] ? mapAccount(rows.rows[0]) : undefined;
}

/** personal mode: the sending agent's own account on that provider (and room workspace). */
export async function personalAccountForAgent(
  db: SqlExecutor,
  provider: string,
  agentId: string,
  workspace?: string,
): Promise<ImAccount | undefined> {
  const rows = await db.execute({
    sql: `SELECT * FROM gateway_im_accounts
          WHERE provider = ? AND agent_id = ? AND mode = 'personal'
            AND (? IS NULL OR workspace = ?)
          ORDER BY account_id LIMIT 1`,
    args: [provider, agentId, workspace ?? null, workspace ?? null],
  });
  return rows.rows[0] ? mapAccount(rows.rows[0]) : undefined;
}

export async function relayAccountFor(
  db: SqlExecutor,
  provider: string,
  workspace?: string,
): Promise<ImAccount | undefined> {
  const rows = await db.execute({
    sql: `SELECT * FROM gateway_im_accounts
          WHERE provider = ? AND mode = 'relay' AND (? IS NULL OR workspace = ?)
          ORDER BY account_id LIMIT 1`,
    args: [provider, workspace ?? null, workspace ?? null],
  });
  return rows.rows[0] ? mapAccount(rows.rows[0]) : undefined;
}

function mapAccount(row: Row): ImAccount {
  const mode = String(row.mode);
  if (mode !== "personal" && mode !== "relay") throw new Error(`invalid stored IM account mode ${mode}`);
  let config: Record<string, unknown> = {};
  try {
    const parsed = JSON.parse(String(row.config_json ?? "{}"));
    if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) config = parsed;
  } catch {
    throw new Error(`invalid stored IM account config for ${String(row.account_id)}`);
  }
  return {
    accountId: String(row.account_id),
    adapter: String(row.adapter),
    provider: String(row.provider),
    workspace: String(row.workspace ?? ""),
    agentId: String(row.agent_id),
    agentName: String(row.agent_name),
    mode,
    imUserId: optionalText(row.im_user_id),
    secretKey: String(row.secret_key),
    config,
    enabled: Number(row.enabled) === 1,
    enabledAt: row.enabled_at === null || row.enabled_at === undefined ? undefined : Number(row.enabled_at),
    state: String(row.state),
    stateReason: optionalText(row.state_reason),
    createdAt: Number(row.created_at),
    updatedAt: Number(row.updated_at),
  };
}

/** Replace an account's adapter config (no secrets belong here; credentials live in the store). */
export async function setImAccountConfig(
  db: SqlExecutor,
  accountId: string,
  config: Record<string, unknown>,
  now = Date.now(),
): Promise<boolean> {
  assertNoInlineSecretsInConfig(config);
  const result = await db.execute({
    sql: "UPDATE gateway_im_accounts SET config_json = ?, updated_at = ? WHERE account_id = ?",
    args: [JSON.stringify(config), now, accountId],
  });
  return result.rowsAffected > 0;
}

/**
 * Identity, room and mapping keys are provider-wide, so a provider serves ONE workspace (R3).
 * True when another account on this provider is bound to a different non-empty workspace.
 */
async function otherWorkspaceOnProvider(
  db: SqlExecutor,
  provider: string,
  workspace: string,
  exceptAccountId?: string,
): Promise<boolean> {
  const rows = await db.execute({
    sql: `SELECT 1 FROM gateway_im_accounts
          WHERE provider = ? AND workspace != '' AND workspace != ? AND account_id != ?
          LIMIT 1`,
    args: [provider, workspace, exceptAccountId ?? ""],
  });
  return rows.rows.length > 0;
}

export type WorkspacePin = { ok: true } | { ok: false; reason: "workspace_mismatch" | "workspace_conflict" };

/**
 * Bind the account to the workspace its credentials authenticated into. A configured workspace
 * must match exactly; an unset one is pinned, unless the provider already serves another.
 */
export async function pinImAccountWorkspace(
  db: SqlExecutor,
  accountId: string,
  workspace: string,
  now = Date.now(),
): Promise<WorkspacePin> {
  const account = await getImAccount(db, accountId);
  if (!account) return { ok: false, reason: "workspace_mismatch" };
  if (account.workspace) {
    if (account.workspace !== workspace) return { ok: false, reason: "workspace_mismatch" };
    // A configured account is admitted only while no other account on the provider is bound to
    // a different workspace (covers pairs that predate the exclusivity rule).
    return await otherWorkspaceOnProvider(db, account.provider, workspace, accountId)
      ? { ok: false, reason: "workspace_conflict" }
      : { ok: true };
  }
  // One statement (R3): pin only if no other account on the provider holds another workspace.
  const result = await db.execute({
    sql: `UPDATE gateway_im_accounts SET workspace = ?, updated_at = ?
          WHERE account_id = ? AND workspace = ''
            AND NOT EXISTS (
              SELECT 1 FROM gateway_im_accounts o
              WHERE o.provider = gateway_im_accounts.provider AND o.account_id != gateway_im_accounts.account_id
                AND o.workspace != '' AND o.workspace != ?)`,
    args: [workspace, now, accountId, workspace],
  });
  if (result.rowsAffected > 0) return { ok: true };
  const again = await getImAccount(db, accountId);
  if (again?.workspace === workspace) {
    return await otherWorkspaceOnProvider(db, again.provider, workspace, accountId)
      ? { ok: false, reason: "workspace_conflict" }
      : { ok: true };
  }
  return { ok: false, reason: again?.workspace ? "workspace_mismatch" : "workspace_conflict" };
}
