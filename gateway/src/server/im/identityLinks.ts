import type { Row } from "@libsql/client";

import { requiredText, type SqlExecutor } from "./db";

/**
 * Links an IM user to an existing local principal (design 2.3). Used for display, policy
 * subjects and "is this the owner". It never changes the caller: IM traffic still enters as
 * the external guest principal, so a link never grants admin through IM.
 */
export interface ImIdentityLink {
  provider: string;
  imUserId: string;
  principalId: string;
  linkedBy: string;
  createdAt: number;
}

export async function linkImIdentity(
  db: SqlExecutor,
  input: Omit<ImIdentityLink, "createdAt">,
  now = Date.now(),
): Promise<ImIdentityLink> {
  const provider = requiredText(input.provider, "provider");
  const imUserId = requiredText(input.imUserId, "imUserId");
  const principalId = requiredText(input.principalId, "principalId");
  const principal = await db.execute({
    sql: "SELECT 1 FROM gateway_principals WHERE principal_id = ? LIMIT 1",
    args: [principalId],
  });
  if (principal.rows.length === 0) throw new Error(`unknown principal ${principalId}`);
  await db.execute({
    sql: `INSERT INTO gateway_im_identity_links (provider, im_user_id, principal_id, linked_by, created_at)
          VALUES (?, ?, ?, ?, ?)
          ON CONFLICT(provider, im_user_id) DO UPDATE SET
            principal_id = excluded.principal_id, linked_by = excluded.linked_by,
            created_at = excluded.created_at`,
    args: [provider, imUserId, principalId, requiredText(input.linkedBy, "linkedBy"), now],
  });
  return (await imIdentityLink(db, provider, imUserId))!;
}

export async function imIdentityLink(
  db: SqlExecutor,
  provider: string,
  imUserId: string,
): Promise<ImIdentityLink | undefined> {
  const rows = await db.execute({
    sql: "SELECT * FROM gateway_im_identity_links WHERE provider = ? AND im_user_id = ? LIMIT 1",
    args: [provider, imUserId],
  });
  return rows.rows[0] ? mapLink(rows.rows[0]) : undefined;
}

export async function listImIdentityLinks(db: SqlExecutor, provider?: string): Promise<ImIdentityLink[]> {
  const rows = provider
    ? await db.execute({ sql: "SELECT * FROM gateway_im_identity_links WHERE provider = ? ORDER BY im_user_id", args: [provider] })
    : await db.execute("SELECT * FROM gateway_im_identity_links ORDER BY provider, im_user_id");
  return rows.rows.map(mapLink);
}

export async function unlinkImIdentity(db: SqlExecutor, provider: string, imUserId: string): Promise<boolean> {
  const result = await db.execute({
    sql: "DELETE FROM gateway_im_identity_links WHERE provider = ? AND im_user_id = ?",
    args: [provider, imUserId],
  });
  return result.rowsAffected > 0;
}

function mapLink(row: Row): ImIdentityLink {
  return {
    provider: String(row.provider),
    imUserId: String(row.im_user_id),
    principalId: String(row.principal_id),
    linkedBy: String(row.linked_by),
    createdAt: Number(row.created_at),
  };
}

/**
 * Reserved principal an IM user is linked to when their IM messages should show as the local
 * operator (Owner's Slack decision, design 8). It carries `guest` access and is never derived
 * from a client key, so it grants nothing: IM traffic keeps the external guest caller shape.
 */
export const LOCAL_OPERATOR_LINK_PRINCIPAL_ID = "local-operator";

export async function ensureOperatorLinkPrincipal(db: SqlExecutor, now = Date.now()): Promise<void> {
  await db.execute({
    sql: `INSERT OR IGNORE INTO gateway_principals (principal_id, kind, access, created_at)
          VALUES (?, 'local.operator.link', 'guest', ?)`,
    args: [LOCAL_OPERATOR_LINK_PRINCIPAL_ID, now],
  });
}

/** Human label for a provider id: "slack" -> "Slack". */
export function providerLabel(provider: string): string {
  return provider ? provider[0]!.toUpperCase() + provider.slice(1) : provider;
}

/**
 * The name an inbound IM message shows on Nexus. Linked to the operator: the operator's name.
 * Linked to another principal with an alias: that alias. Otherwise `<display name> (<Provider>)`,
 * so an IM user cannot take an agent's or a local human's name by picking a display name.
 */
export async function imSenderName(
  db: SqlExecutor,
  input: { provider: string; imUserId: string; displayName?: string; operatorName: () => string },
): Promise<string> {
  const link = await imIdentityLink(db, input.provider, input.imUserId);
  if (link?.principalId === LOCAL_OPERATOR_LINK_PRINCIPAL_ID) return input.operatorName();
  if (link) {
    const alias = await db.execute({
      sql: "SELECT alias FROM gateway_principal_aliases WHERE principal_id = ? ORDER BY alias LIMIT 1",
      args: [link.principalId],
    });
    if (alias.rows[0]?.alias) return String(alias.rows[0].alias);
  }
  const display = input.displayName?.trim().replace(/[\r\n\t]+/g, " ").slice(0, 80) || input.imUserId;
  return `${display} (${providerLabel(input.provider)})`;
}
