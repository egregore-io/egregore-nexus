import { randomBytes } from "node:crypto";

import type { Row } from "@libsql/client";

import { requiredText, type SqlExecutor } from "./db";

export type ImPolicyAction = "deliver" | "send";
export type ImPolicyEffect = "allow" | "deny";
export type ImPolicyDecision = "allow" | "deny";

/**
 * One declarative rule (design section 4). `subject`: `principal:<id>` | `im:<provider>:<user>`
 * | `*`. `resource`: `im:<provider>/<room>` | `im:<provider>/dm` | a prefix ending in `*`.
 * `accountId` undefined means every account.
 */
export interface ImPolicyRule {
  ruleId: string;
  accountId?: string;
  subject: string;
  resource: string;
  action: ImPolicyAction;
  effect: ImPolicyEffect;
  createdAt: number;
}

export async function addImPolicyRule(
  db: SqlExecutor,
  input: Omit<ImPolicyRule, "ruleId" | "createdAt"> & { ruleId?: string },
  now = Date.now(),
): Promise<ImPolicyRule> {
  const ruleId = input.ruleId?.trim() || `imr_${randomBytes(12).toString("hex")}`;
  if (input.action !== "deliver" && input.action !== "send") throw new Error(`unsupported IM policy action ${String(input.action)}`);
  if (input.effect !== "allow" && input.effect !== "deny") throw new Error(`unsupported IM policy effect ${String(input.effect)}`);
  const subject = requiredText(input.subject, "subject");
  // agent:<name> names the Nexus sender of an outbound (send) message.
  if (subject !== "*" && !/^(principal:|im:|agent:)/.test(subject)) throw new Error(`unsupported IM policy subject ${subject}`);
  // Outbound (send) rules can only be matched on what the outbound path witnesses: the Nexus
  // sender (agent:<name>) or everyone (*). A principal:/im: send rule could never match, so it
  // is refused rather than stored as a silent no-op (R4).
  if (input.action === "send" && subject !== "*" && !subject.startsWith("agent:")) {
    throw new Error(`unsupported IM policy subject ${subject} for action send (use agent:<name> or *)`);
  }
  const resource = requiredText(input.resource, "resource");
  if (!resource.startsWith("im:")) throw new Error(`unsupported IM policy resource ${resource}`);
  await db.execute({
    sql: `INSERT INTO gateway_im_policy (rule_id, account_id, subject, resource, action, effect, created_at)
          VALUES (?, ?, ?, ?, ?, ?, ?)`,
    args: [ruleId, input.accountId?.trim() || null, subject, resource, input.action, input.effect, now],
  });
  return { ruleId, accountId: input.accountId?.trim() || undefined, subject, resource,
    action: input.action, effect: input.effect, createdAt: now };
}

export async function listImPolicyRules(db: SqlExecutor): Promise<ImPolicyRule[]> {
  const rows = await db.execute("SELECT * FROM gateway_im_policy ORDER BY created_at, rule_id");
  return rows.rows.map(mapRule);
}

export async function removeImPolicyRule(db: SqlExecutor, ruleId: string): Promise<boolean> {
  const result = await db.execute({ sql: "DELETE FROM gateway_im_policy WHERE rule_id = ?", args: [ruleId] });
  return result.rowsAffected > 0;
}

export interface ImPolicyQuery {
  accountId?: string;
  /** Every subject the sender answers to; `*` rules always match. */
  subjects: readonly string[];
  resource: string;
  action: ImPolicyAction;
}

/** Declarative rules only. Deny wins; `undefined` means no rule matched. */
export async function evaluateImPolicy(
  db: SqlExecutor,
  query: ImPolicyQuery,
): Promise<ImPolicyDecision | undefined> {
  const rows = await db.execute({
    sql: `SELECT * FROM gateway_im_policy
          WHERE action = ? AND (account_id IS NULL OR account_id = ?)`,
    args: [query.action, query.accountId ?? ""],
  });
  let decision: ImPolicyDecision | undefined;
  for (const rule of rows.rows.map(mapRule)) {
    if (rule.subject !== "*" && !query.subjects.includes(rule.subject)) continue;
    if (!resourceMatches(rule.resource, query.resource)) continue;
    if (rule.effect === "deny") return "deny";
    decision = "allow";
  }
  return decision;
}

function resourceMatches(rule: string, resource: string): boolean {
  return rule.endsWith("*") ? resource.startsWith(rule.slice(0, -1)) : rule === resource;
}

/** The facts an `im.dm_policy` decision sees: ids and a length, never the message body. */
export interface ImDmPolicyEvent {
  provider: string;
  /** The receiving account ('' for a legacy manifest-level transport). */
  accountId: string;
  chatId: string;
  sender: {
    principalId: string;
    imUserId: string;
    /** The local principal this IM user is linked to, if any (im_identity_links). */
    linkedPrincipalId?: string;
  };
  textLength: number;
}

/**
 * LANE 3C SEAM: the `im.dm_policy` decision hook. Lane 3c wires the hooks.d event adapter
 * here (TransportHostOptions.imSeams.dmPolicy). Contract: return "allow" or "deny" to decide,
 * or undefined to keep the rule outcome. A throw or rejection is a deny (fails closed).
 */
export type ImDmPolicyHook = (
  event: ImDmPolicyEvent,
  context: { ruleDecision: ImPolicyDecision | undefined },
) => Promise<ImPolicyDecision | undefined>;

/** The SDK-programmable IM seams. Only `dmPolicy` is consulted today; 3c adds the rest. */
export interface ImPolicySeams {
  dmPolicy?: ImDmPolicyHook;
}

export interface ImDmPolicyResult {
  decision: ImPolicyDecision;
  source: "rule" | "hook" | "hook_failed" | "default";
}

export function dmPolicySubjects(event: ImDmPolicyEvent): string[] {
  const subjects = [`principal:${event.sender.principalId}`, `im:${event.provider}:${event.sender.imUserId}`];
  if (event.sender.linkedPrincipalId) subjects.push(`principal:${event.sender.linkedPrincipalId}`);
  return subjects;
}

/**
 * DMs are blocked by default. Order: an explicit deny rule is final; then the hook (which may
 * allow with no rule, or narrow an allow to deny); then an allow rule; otherwise deny.
 */
export async function decideDmPolicy(
  db: SqlExecutor,
  event: ImDmPolicyEvent,
  hook?: ImDmPolicyHook,
): Promise<ImDmPolicyResult> {
  const ruleDecision = await evaluateImPolicy(db, {
    accountId: event.accountId,
    subjects: dmPolicySubjects(event),
    resource: `im:${event.provider}/dm`,
    action: "deliver",
  });
  if (ruleDecision === "deny") return { decision: "deny", source: "rule" };
  if (hook) {
    let hooked: ImPolicyDecision | undefined;
    try {
      hooked = await hook(event, { ruleDecision });
    } catch {
      return { decision: "deny", source: "hook_failed" };
    }
    if (hooked === "allow" || hooked === "deny") return { decision: hooked, source: "hook" };
    if (hooked !== undefined) return { decision: "deny", source: "hook_failed" };
  }
  if (ruleDecision === "allow") return { decision: "allow", source: "rule" };
  return { decision: "deny", source: "default" };
}

function mapRule(row: Row): ImPolicyRule {
  return {
    ruleId: String(row.rule_id),
    accountId: row.account_id === null || row.account_id === undefined ? undefined : String(row.account_id),
    subject: String(row.subject),
    resource: String(row.resource),
    action: String(row.action) as ImPolicyAction,
    effect: String(row.effect) as ImPolicyEffect,
    createdAt: Number(row.created_at),
  };
}
