import { LOCAL_OPERATOR_LINK_PRINCIPAL_ID } from "./identityLinks";
import type { SqlExecutor } from "./db";

/**
 * Mention translation between Nexus `@name` and IM-native user mentions (Slack `<@U123>`), so
 * The operator gets real Slack notifications and agents see Nexus names. Only names Nexus knows are
 * translated: local IM accounts (their agent name) and identity links (the operator, aliases).
 */
export interface ImMentionDirectory {
  byName: Map<string, string>;
  byUserId: Map<string, string>;
}

export async function imMentionDirectory(
  db: SqlExecutor,
  provider: string,
  operatorName: () => string,
): Promise<ImMentionDirectory> {
  const byName = new Map<string, string>();
  const byUserId = new Map<string, string>();
  const accounts = await db.execute({
    sql: `SELECT agent_name, im_user_id, mode FROM gateway_im_accounts
          WHERE provider = ? AND im_user_id IS NOT NULL ORDER BY account_id`,
    args: [provider],
  });
  for (const row of accounts.rows) {
    const name = String(row.agent_name);
    const userId = String(row.im_user_id);
    byUserId.set(userId, name);
    // A relay bot speaks for many agents; only personal accounts ARE the named agent.
    if (String(row.mode) === "personal" && !byName.has(name)) byName.set(name, userId);
  }
  const links = await db.execute({
    sql: `SELECT l.im_user_id, l.principal_id,
                 (SELECT alias FROM gateway_principal_aliases a WHERE a.principal_id = l.principal_id
                  ORDER BY alias LIMIT 1) AS alias
          FROM gateway_im_identity_links l WHERE l.provider = ? ORDER BY l.created_at, l.im_user_id`,
    args: [provider],
  });
  for (const row of links.rows) {
    const userId = String(row.im_user_id);
    const name = String(row.principal_id) === LOCAL_OPERATOR_LINK_PRINCIPAL_ID
      ? operatorName()
      : row.alias ? String(row.alias) : undefined;
    if (!name) continue;
    if (!byUserId.has(userId)) byUserId.set(userId, name);
    if (!byName.has(name)) byName.set(name, userId);
  }
  return { byName, byUserId };
}

const SLACK_MENTION = /<@([UW][A-Z0-9]{2,})(?:\|[^>]*)?>/g;
const NEXUS_MENTION = /(^|[^\w<@])@([A-Za-z0-9][\w.-]*[\w]|[A-Za-z0-9])/g;

/** `<@U123>` -> `@name` for users Nexus knows; others stay as they are. */
export function inboundMentions(text: string, directory: ImMentionDirectory): string {
  return text.replace(SLACK_MENTION, (whole, userId: string) => {
    const name = directory.byUserId.get(userId);
    return name ? `@${name}` : whole;
  });
}

/** `@name` -> `<@U123>` for names Nexus can resolve to an IM user. */
export function outboundMentions(text: string, directory: ImMentionDirectory): string {
  return text.replace(NEXUS_MENTION, (whole, lead: string, name: string) => {
    const userId = directory.byName.get(name);
    return userId ? `${lead}<@${userId}>` : whole;
  });
}
