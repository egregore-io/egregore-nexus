// MCP access-control list for the Gateway's MCP hub proxy.
//
// One Gateway-owned document decides who may `list` and `call` hub tools and who may
// `provide` (register and serve) a hub provider. Scopes stay the credential cap: access is
// scope AND ACL. The document is read per request (no cache), so a PUT takes effect on the
// next request, and so does a role switch in agent metadata.
//
// Decision rule for one (subject facts, action, target):
//   1. Collect entries whose actions include the action, whose resource covers the target and
//      whose subject matches the caller.
//   2. Precedence by subject tier: explicit `agent:`/`principal:` entries, then `role:` entries,
//      then `group:` entries (built-ins included). The most specific tier with at least one
//      matching entry decides; inside it a deny beats an allow.
//   3. No matching entry: deny.
// Remote Principals match only entries that name them (`agent:`/`principal:`) or user-defined
// groups that list them; built-in groups and roles cover local agents/Principals only.
import type { Client, InStatement, ResultSet } from "@libsql/client";

import type { GatewayCallerIdentity } from "@server/api/http";
import { allocateDurableSequenceId } from "@server/store/durableSequences";
import {
  MCP_ACL_ROLE_ID_PATTERN,
  mcpAclDocumentSchema,
  mcpAclResourceKind,
  type McpAclDocumentBody,
} from "@server/api/schemas";
import { Kind, Locality, Tier } from "@shared/types";
import { tierFromToken } from "@server/auth/principal";

export type McpAclAction = "list" | "call" | "provide";
export const MCP_ACL_ACTIONS: readonly McpAclAction[] = ["list", "call", "provide"];
export type McpAclEffect = "allow" | "deny";

export interface McpAclEntry {
  // Later: entries added by link grants (remote access) will carry a read-only `source` naming
  // the grant; operators edit only entries without one. Link grants do not exist yet.
  subject: string;
  resource: string;
  actions: McpAclAction[];
  effect?: McpAclEffect;
  note?: string;
}

export interface McpAclDocument {
  version: 1;
  groups: Record<string, string[]>;
  entries: McpAclEntry[];
}

/** Seeded document served (and enforced) while no ACL row exists. Provide is operator-only. */
export const DEFAULT_MCP_ACL: McpAclDocument = Object.freeze({
  version: 1,
  groups: {},
  entries: [
    { subject: "group:@local-agents", resource: "*", actions: ["list", "call"] },
    { subject: "group:@operators", resource: "*", actions: ["list", "call", "provide"] },
  ],
}) as McpAclDocument;

export interface McpAclState {
  revision: number;
  acl: McpAclDocument;
  isDefault: boolean;
  updatedAt?: number;
  updatedBy?: string;
}

/** One entry- or group-level difference between two ACL documents. */
export type McpAclChange =
  | {
      op: "add" | "remove" | "change";
      entryIndex?: number;
      subject: string;
      resource: string;
      actions?: { from: McpAclAction[] | null; to: McpAclAction[] | null };
      effect?: { from: McpAclEffect | null; to: McpAclEffect | null };
    }
  | {
      op: "add" | "remove" | "change";
      group: string;
      members: { from: string[] | null; to: string[] | null };
    }
  | {
      /**
       * An agent's `metadata.role` changed (operator-only; see the daemon's agent-metadata
       * guard). The ACL document itself did not change: the record's `revision`/`acl` are the
       * ACL in effect when the role changed.
       */
      op: "role";
      agentId: string;
      role: { from: string | null; to: string | null };
      /** Agent-metadata revision that carried the change. */
      metadataRevision: number;
    };

export interface McpAclAuditRecord {
  id: number;
  revision: number;
  actor: string;
  at: number;
  changes: McpAclChange[];
  acl: McpAclDocument;
}

export type McpAclPutResult =
  | { ok: true; state: McpAclState; changes: McpAclChange[] }
  | { ok: false; currentRevision: number };

export type McpAccessDenialReason = "scope" | "owner" | "acl";

export interface McpAccessDenial {
  at: number;
  /** Stable caller identity (agent:/principal:/kind:locality:project:name), never a token. */
  subject: string;
  resource: string;
  action: McpAclAction;
  reason: McpAccessDenialReason;
  decidedBy: McpAclDecidedBy | null;
}

/** Newest denials kept; older rows are pruned in the same transaction as each insert. */
export const MCP_ACCESS_DENIALS_RETENTION = 10_000;

export interface McpKnownAgent {
  agentId: string;
  name?: string;
  tier: Tier;
  /** Current metadata role (validated), if any. */
  role?: string;
}

/** Storage seam for the ACL document, its audit trail, the denial log and the agent directory. */
export interface McpAclStore {
  get(): Promise<McpAclState>;
  /** Compare-and-set: applies only when the stored revision equals `expectedRevision`. */
  put(acl: McpAclDocument, expectedRevision: number, actor: string): Promise<McpAclPutResult>;
  /** Newest first. */
  audit(limit: number): Promise<McpAclAuditRecord[]>;
  /** Best-effort append (callers ignore failures). */
  recordDenial(denial: Omit<McpAccessDenial, "at">): Promise<void>;
  /** Newest first, optionally for one subject. */
  denials(query: { limit: number; subject?: string }): Promise<McpAccessDenial[]>;
  /** Known local agents with their current role, at most `limit` (ordered by agent id). */
  knownAgents(limit: number): Promise<McpKnownAgent[]>;
}

/** Current role of a caller (agent metadata), or undefined. Called per request. */
export type McpRoleResolver = (caller: GatewayCallerIdentity) => Promise<string | undefined>;

/**
 * Agent metadata key that carries the agent's current roleId (plain string; null/absent = none).
 * Only a local operator can set, change or clear it: the daemon refuses any other `metadata.set`
 * that would change it, and the Gateway refuses early (see handlers.ts patchMetadata).
 */
export const MCP_ROLE_METADATA_KEY = "role";

/** Daemon-owned agent metadata key holding the agent's ACL audit trail (`{ last, events }`). */
export const AGENT_ACL_AUDIT_METADATA_KEY = "nexusAclAudit";

// ── subject facts ─────────────────────────────────────────────────────────────

export interface McpAclSubjectFacts {
  agentId?: string;
  principalId?: string;
  kind: Kind;
  locality: Locality;
  tier: Tier;
  /** Only honoured for local agents. */
  role?: string;
}

/** Defaults match the rest of the Gateway: absent kind = agent, locality = local, tier = agent. */
export function mcpAclFactsFor(caller: GatewayCallerIdentity, role?: string): McpAclSubjectFacts {
  return {
    ...(caller.agentId ? { agentId: caller.agentId } : {}),
    ...(caller.principalId ? { principalId: caller.principalId } : {}),
    kind: caller.kind ?? Kind.Agent,
    locality: caller.locality ?? Locality.Local,
    tier: caller.tier ?? Tier.Agent,
    ...(role ? { role } : {}),
  };
}

export function isLocalAgent(facts: Pick<McpAclSubjectFacts, "kind" | "locality">): boolean {
  return facts.kind === Kind.Agent && facts.locality === Locality.Local;
}

function inBuiltinGroup(name: string, facts: McpAclSubjectFacts): boolean {
  if (facts.locality !== Locality.Local) return false;
  if (name === "@local-agents") return facts.kind === Kind.Agent;
  if (name === "@operators") return facts.tier === Tier.Admin;
  return false;
}

function memberMatches(member: string, facts: McpAclSubjectFacts): boolean {
  if (member.startsWith("agent:")) return facts.agentId !== undefined && member.slice(6) === facts.agentId;
  if (member.startsWith("principal:")) return facts.principalId !== undefined && member.slice(10) === facts.principalId;
  return false;
}

export type McpAclSubjectTier = "agent" | "principal" | "role" | "group";

function subjectTier(subject: string): McpAclSubjectTier | null {
  if (subject.startsWith("agent:")) return "agent";
  if (subject.startsWith("principal:")) return "principal";
  if (subject.startsWith("role:")) return "role";
  if (subject.startsWith("group:")) return "group";
  return null;
}

/** Precedence rank: lower decides first. agent/principal share the explicit tier. */
function tierRank(tier: McpAclSubjectTier): number {
  return tier === "agent" || tier === "principal" ? 0 : tier === "role" ? 1 : 2;
}

export function mcpAclSubjectMatches(doc: McpAclDocument, subject: string, facts: McpAclSubjectFacts): boolean {
  if (subject.startsWith("agent:") || subject.startsWith("principal:")) return memberMatches(subject, facts);
  if (subject.startsWith("role:")) {
    return isLocalAgent(facts) && facts.role !== undefined && subject.slice(5) === facts.role;
  }
  if (subject.startsWith("group:")) {
    const name = subject.slice(6);
    if (name.startsWith("@")) return inBuiltinGroup(name, facts);
    const members = Object.prototype.hasOwnProperty.call(doc.groups, name) ? doc.groups[name]! : [];
    return members.some((member) => memberMatches(member, facts));
  }
  return false;
}

/** Group names (built-ins first) the subject belongs to. */
export function mcpAclMatchedGroups(doc: McpAclDocument, facts: McpAclSubjectFacts): string[] {
  const builtins = ["@local-agents", "@operators"].filter((name) => inBuiltinGroup(name, facts));
  const user = Object.keys(doc.groups).filter((name) => doc.groups[name]!.some((m) => memberMatches(m, facts)));
  return [...builtins, ...user];
}

// ── resources ─────────────────────────────────────────────────────────────────

export type McpAclTarget = { type: "provider"; provider: string } | { type: "tool"; name: string };

/** Local hub wire tool `<provider>__<tool>`; remote `<node>__<provider>__<tool>` returns null. */
function toolProvider(name: string): string | null {
  const parts = name.split("__");
  return parts.length === 2 && parts[0] && parts[1] ? parts[0] : null;
}

/**
 * `*` covers everything; `<provider>` covers that provider and its tools; `<prefix>*` covers
 * providers whose id starts with the prefix and their tools; `<provider>__*` covers that
 * provider's tools; `<provider>__<tool>` covers that one tool. Remote three-part tool names are
 * covered by `*` only.
 */
export function mcpAclResourceCovers(resource: string, target: McpAclTarget): boolean {
  const kind = mcpAclResourceKind(resource);
  if (kind === "all") return true;
  if (kind === null) return false;
  const provider = target.type === "provider" ? target.provider : toolProvider(target.name);
  switch (kind) {
    case "provider":
      return provider === resource;
    case "provider_prefix":
      return provider !== null && provider.startsWith(resource.slice(0, -1));
    case "provider_tools":
      return target.type === "tool" && provider === resource.slice(0, -3);
    case "tool":
      return target.type === "tool" && target.name === resource;
  }
}

// ── decision ──────────────────────────────────────────────────────────────────

/** `default` labels group-tier entries of the seeded default document (no ACL stored yet). */
export type McpAclDecisionTier = McpAclSubjectTier | "default";

export interface McpAclConsidered {
  tier: McpAclDecisionTier;
  subject: string;
  entryIndex: number;
  effect: McpAclEffect;
  resource: string;
  /** Short human text, e.g. "allow by role builder (entry 4)". */
  label: string;
}

export interface McpAclDecidedBy {
  tier: McpAclDecisionTier;
  subject: string;
  entryIndex: number;
  effect: McpAclEffect;
  label: string;
}

/** "deny by agent a_x (entry 2)", "allow by default group @local-agents (entry 0)". */
export function mcpAclEntryLabel(tier: McpAclDecisionTier, subject: string, effect: McpAclEffect, entryIndex: number): string {
  const colon = subject.indexOf(":");
  const kind = subject.slice(0, colon);
  const name = subject.slice(colon + 1);
  const who = tier === "default" ? `default ${kind} ${name}` : `${kind} ${name}`;
  return `${effect} by ${who} (entry ${entryIndex})`;
}

export interface McpAclDecision {
  decision: McpAclEffect;
  /** null = no entry matched (default deny). */
  decidedBy: McpAclDecidedBy | null;
  /** Every matching entry in evaluation order: explicit tier, role tier, group tier. */
  considered: McpAclConsidered[];
}

export interface McpAclEvaluateOptions {
  /** The document is the seeded default: label its group entries `default`. */
  isDefault?: boolean;
}

export function evaluateMcpAcl(
  doc: McpAclDocument,
  facts: McpAclSubjectFacts,
  action: McpAclAction,
  target: McpAclTarget,
  options: McpAclEvaluateOptions = {},
): McpAclDecision {
  const matching: Array<{ rank: number; entry: McpAclConsidered }> = [];
  doc.entries.forEach((entry, index) => {
    if (!entry.actions.includes(action)) return;
    const tier = subjectTier(entry.subject);
    if (!tier) return;
    if (!mcpAclResourceCovers(entry.resource, target)) return;
    if (!mcpAclSubjectMatches(doc, entry.subject, facts)) return;
    const labelTier: McpAclDecisionTier = tier === "group" && options.isDefault ? "default" : tier;
    const effect = entry.effect ?? "allow";
    matching.push({
      rank: tierRank(tier),
      entry: {
        tier: labelTier,
        subject: entry.subject,
        entryIndex: index,
        effect,
        resource: entry.resource,
        label: mcpAclEntryLabel(labelTier, entry.subject, effect, index),
      },
    });
  });
  matching.sort((a, b) => a.rank - b.rank || a.entry.entryIndex - b.entry.entryIndex);
  const considered = matching.map((m) => m.entry);
  if (!matching.length) return { decision: "deny", decidedBy: null, considered };
  // The most specific tier with a match decides; inside it a deny beats an allow.
  const bestRank = matching[0]!.rank;
  const tierEntries = matching.filter((m) => m.rank === bestRank).map((m) => m.entry);
  const decider = tierEntries.find((e) => e.effect === "deny") ?? tierEntries[0]!;
  return {
    decision: decider.effect,
    decidedBy: {
      tier: decider.tier, subject: decider.subject, entryIndex: decider.entryIndex,
      effect: decider.effect, label: decider.label,
    },
    considered,
  };
}

export function mcpAclAllows(
  doc: McpAclDocument,
  facts: McpAclSubjectFacts,
  action: McpAclAction,
  target: McpAclTarget,
): boolean {
  return evaluateMcpAcl(doc, facts, action, target).decision === "allow";
}

function docUsesRoles(doc: McpAclDocument): boolean {
  return doc.entries.some((entry) => entry.subject.startsWith("role:"));
}

/** Validated roleId or undefined (non-string or grammar-invalid counts as no role). */
export function normalizeRoleId(value: unknown): string | undefined {
  return typeof value === "string" && MCP_ACL_ROLE_ID_PATTERN.test(value) ? value : undefined;
}

export interface McpAccessSeams {
  mcpAcl?: McpAclStore;
  mcpRoles?: McpRoleResolver;
}

export interface McpAccess {
  state: McpAclState;
  facts: McpAclSubjectFacts;
  decide(action: McpAclAction, target: McpAclTarget): McpAclDecision;
  allows(action: McpAclAction, target: McpAclTarget): boolean;
}

/**
 * Load the ACL and the caller's facts for one request. A missing store means the seeded
 * default. The role is looked up only for local agents and only when some entry names a role.
 * Store or role-lookup failures throw: callers fail closed.
 */
export async function loadMcpAccess(seams: McpAccessSeams, caller: GatewayCallerIdentity): Promise<McpAccess> {
  const state = seams.mcpAcl ? await seams.mcpAcl.get() : defaultMcpAclState();
  const base = mcpAclFactsFor(caller);
  let role: string | undefined;
  if (isLocalAgent(base) && caller.agentId && seams.mcpRoles && docUsesRoles(state.acl)) {
    role = normalizeRoleId(await seams.mcpRoles(caller));
  }
  const facts = role ? { ...base, role } : base;
  const decide = (action: McpAclAction, target: McpAclTarget) =>
    evaluateMcpAcl(state.acl, facts, action, target, { isDefault: state.isDefault });
  return {
    state,
    facts,
    decide,
    allows: (action, target) => decide(action, target).decision === "allow",
  };
}

/**
 * A local operator: Admin tier, local locality (absent = local) and human kind (absent = human,
 * matching command ingress). Remote Admin Principals and agents of any tier are not operators.
 */
export function isLocalOperator(caller: GatewayCallerIdentity | undefined): boolean {
  if (!caller) return false;
  return (caller.tier ?? Tier.Agent) === Tier.Admin
    && (caller.locality ?? Locality.Local) === Locality.Local
    && (caller.kind ?? Kind.Human) === Kind.Human
    && !caller.agentId;
}

/** Stable audit identity for the editor of the ACL: principalId, else kind:locality:project:name. */
export function mcpAclActor(caller: GatewayCallerIdentity): string {
  if (caller.principalId) return caller.principalId;
  return `${caller.kind ?? Kind.Agent}:${caller.locality ?? Locality.Local}:${caller.project}:${caller.name}`;
}

export function defaultMcpAclState(): McpAclState {
  return { revision: 0, acl: cloneDoc(DEFAULT_MCP_ACL), isDefault: true };
}

function cloneDoc(doc: McpAclDocument): McpAclDocument {
  return JSON.parse(JSON.stringify(doc)) as McpAclDocument;
}

/** Parse a stored document; a stored document that no longer validates is an error (fail closed). */
export function parseStoredMcpAcl(json: string): McpAclDocument {
  const parsed = mcpAclDocumentSchema.safeParse(JSON.parse(json));
  if (!parsed.success) throw new Error("stored MCP ACL document is invalid");
  return parsed.data as McpAclDocumentBody as McpAclDocument;
}

// ── audit diff ────────────────────────────────────────────────────────────────

/**
 * Entry differences keyed by (subject, resource, occurrence), plus group membership changes.
 * `entryIndex` is the index in the new document (the old one for removals).
 */
export function diffMcpAcl(before: McpAclDocument, after: McpAclDocument): McpAclChange[] {
  const keyed = (doc: McpAclDocument) => {
    const seen = new Map<string, number>();
    const out = new Map<string, { index: number; entry: McpAclEntry }>();
    doc.entries.forEach((entry, index) => {
      const base = JSON.stringify([entry.subject, entry.resource]);
      const n = seen.get(base) ?? 0;
      seen.set(base, n + 1);
      out.set(`${base}#${n}`, { index, entry });
    });
    return out;
  };
  const oldEntries = keyed(before);
  const newEntries = keyed(after);
  const changes: McpAclChange[] = [];
  const sameActions = (a: McpAclAction[], b: McpAclAction[]) =>
    a.length === b.length && [...a].sort().join(",") === [...b].sort().join(",");
  for (const [key, { index, entry }] of newEntries) {
    const prev = oldEntries.get(key);
    const effect = entry.effect ?? "allow";
    if (!prev) {
      changes.push({ op: "add", entryIndex: index, subject: entry.subject, resource: entry.resource,
        actions: { from: null, to: entry.actions }, effect: { from: null, to: effect } });
      continue;
    }
    const prevEffect = prev.entry.effect ?? "allow";
    const actionsChanged = !sameActions(prev.entry.actions, entry.actions);
    if (actionsChanged || prevEffect !== effect) {
      changes.push({
        op: "change", entryIndex: index, subject: entry.subject, resource: entry.resource,
        ...(actionsChanged ? { actions: { from: prev.entry.actions, to: entry.actions } } : {}),
        ...(prevEffect !== effect ? { effect: { from: prevEffect, to: effect } } : {}),
      });
    }
  }
  for (const [key, { index, entry }] of oldEntries) {
    if (newEntries.has(key)) continue;
    changes.push({ op: "remove", entryIndex: index, subject: entry.subject, resource: entry.resource,
      actions: { from: entry.actions, to: null }, effect: { from: entry.effect ?? "allow", to: null } });
  }
  const groupNames = new Set([...Object.keys(before.groups), ...Object.keys(after.groups)]);
  for (const group of [...groupNames].sort()) {
    const from = Object.prototype.hasOwnProperty.call(before.groups, group) ? before.groups[group]! : null;
    const to = Object.prototype.hasOwnProperty.call(after.groups, group) ? after.groups[group]! : null;
    if (from && to && [...from].sort().join("\n") === [...to].sort().join("\n")) continue;
    changes.push({ op: !from ? "add" : !to ? "remove" : "change", group, members: { from, to } });
  }
  return changes;
}

/** Stable subject label for the denial log: agent:<id>, principal:<id>, else kind:locality:project:name. */
export function mcpAclSubjectLabel(caller: GatewayCallerIdentity): string {
  if (caller.agentId) return `agent:${caller.agentId}`;
  if (caller.principalId) return `principal:${caller.principalId}`;
  return `${caller.kind ?? Kind.Agent}:${caller.locality ?? Locality.Local}:${caller.project}:${caller.name}`;
}

/** Best-effort denial record; never fails the request. */
export async function recordMcpDenial(
  store: McpAclStore | undefined,
  caller: GatewayCallerIdentity,
  resource: string,
  action: McpAclAction,
  reason: McpAccessDenialReason,
  decidedBy: McpAclDecidedBy | null = null,
): Promise<void> {
  if (!store) return;
  try {
    await store.recordDenial({ subject: mcpAclSubjectLabel(caller), resource, action, reason, decidedBy });
  } catch {
    // The denial itself already happened; logging is diagnostic only.
  }
}

// ── stores ────────────────────────────────────────────────────────────────────

/** In-memory store (tests and tooling). */
export function createMemoryMcpAclStore(options: {
  now?: () => number;
  initial?: McpAclDocument;
  agents?: McpKnownAgent[];
} = {}): McpAclStore {
  const now = options.now ?? Date.now;
  let state: McpAclState = options.initial
    ? { revision: 1, acl: cloneDoc(options.initial), isDefault: false, updatedAt: now(), updatedBy: "test" }
    : defaultMcpAclState();
  const audit: McpAclAuditRecord[] = [];
  let denials: McpAccessDenial[] = [];
  return {
    async get() {
      return { ...state, acl: cloneDoc(state.acl) };
    },
    async put(acl, expectedRevision, actor) {
      if (expectedRevision !== state.revision) return { ok: false, currentRevision: state.revision };
      const at = now();
      const changes = diffMcpAcl(state.acl, acl);
      state = { revision: state.revision + 1, acl: cloneDoc(acl), isDefault: false, updatedAt: at, updatedBy: actor };
      audit.push({ id: audit.length + 1, revision: state.revision, actor, at, changes, acl: cloneDoc(acl) });
      return { ok: true, state: { ...state, acl: cloneDoc(state.acl) }, changes };
    },
    async audit(limit) {
      return audit.slice(-limit).reverse().map((row) => ({ ...row, acl: cloneDoc(row.acl) }));
    },
    async recordDenial(denial) {
      denials.push({ at: now(), ...denial });
      if (denials.length > MCP_ACCESS_DENIALS_RETENTION) denials = denials.slice(-MCP_ACCESS_DENIALS_RETENTION);
    },
    async denials({ limit, subject }) {
      return denials.filter((d) => !subject || d.subject === subject).slice(-limit).reverse();
    },
    async knownAgents(limit) {
      return (options.agents ?? []).slice(0, limit);
    },
  };
}

/**
 * T-1868 boundary-clean MCP ACL store over Gateway-owned `gateway_mcp_acl` (singleton row),
 * `gateway_mcp_acl_audit`, and `gateway_mcp_access_denials` tables (portable SQL, zero
 * `AUTOINCREMENT`, zero SQLite-only `changes()`, atomic `db.batch` compatible with both
 * `PluginDbClientAdapter` and libsql). Agent directory/metadata reads strictly use declared
 * `identities_directory_v1` and `identities_metadata_v1` read-only views.
 */
export function createDbMcpAclStore(
  getDb: () => Promise<Client> | Client,
  options: { now?: () => number } = {},
): McpAclStore {
  const now = options.now ?? Date.now;

  async function read(db: Client): Promise<McpAclState> {
    const res = await db.execute(
      "SELECT revision, doc_json, updated_at, updated_by FROM gateway_mcp_acl WHERE id = 1",
    );
    const row = res.rows[0];
    if (!row) return defaultMcpAclState();
    return {
      revision: Number(row.revision),
      acl: parseStoredMcpAcl(String(row.doc_json)),
      isDefault: false,
      updatedAt: Number(row.updated_at),
      updatedBy: String(row.updated_by),
    };
  }

  return {
    async get() {
      return read(await getDb());
    },

    async put(acl, expectedRevision, actor) {
      const db = await getDb();
      const previous = await read(db);
      if (previous.revision !== expectedRevision) {
        return { ok: false, currentRevision: previous.revision };
      }
      const changes = diffMcpAcl(previous.acl, acl);
      const revision = expectedRevision + 1;
      const docJson = JSON.stringify(acl);
      const changesJson = JSON.stringify(changes);
      const at = now();

      // Atomic compare-and-set + audit insert in one write batch (portable ANSI SQL, zero
      // `changes()` and zero `AUTOINCREMENT`, works identically on PluginDbClientAdapter and libsql).
      const aclWrite: InStatement =
        expectedRevision === 0
          ? {
              sql: `INSERT INTO gateway_mcp_acl (id, revision, doc_json, updated_at, updated_by)
                    SELECT 1, ?, ?, ?, ?
                    WHERE NOT EXISTS (SELECT 1 FROM gateway_mcp_acl WHERE id = 1)`,
              args: [revision, docJson, at, actor],
            }
          : {
              sql: `UPDATE gateway_mcp_acl
                    SET revision = ?, doc_json = ?, updated_at = ?, updated_by = ?
                    WHERE id = 1 AND revision = ?`,
              args: [revision, docJson, at, actor, expectedRevision],
            };
      const auditId = await allocateDurableSequenceId(db, "gateway_mcp_acl_audit");
      const auditWrite: InStatement = {
        sql: `INSERT INTO gateway_mcp_acl_audit (id, revision, actor, at, doc_json, changes_json)
              SELECT ?, ?, ?, ?, ?, ?
              WHERE EXISTS (SELECT 1 FROM gateway_mcp_acl WHERE id = 1 AND revision = ?)
                AND NOT EXISTS (
                  SELECT 1 FROM gateway_mcp_acl_audit
                  WHERE revision = ? AND changes_json NOT LIKE '[{"op":"role"%'
                )`,
        args: [auditId, revision, actor, at, docJson, changesJson, revision, revision],
      };

      const results = await db.batch([aclWrite, auditWrite], "write");
      const applied = results[0]?.rowsAffected ?? 0;
      if (applied !== 1) {
        return { ok: false, currentRevision: (await read(db)).revision };
      }
      return {
        ok: true,
        state: {
          revision,
          acl: cloneDoc(acl),
          isDefault: false,
          updatedAt: at,
          updatedBy: actor,
        },
        changes,
      };
    },

    async audit(limit) {
      const db = await getDb();
      const res = await db.execute({
        sql: "SELECT id, revision, actor, at, doc_json, changes_json FROM gateway_mcp_acl_audit ORDER BY id DESC LIMIT ?",
        args: [limit],
      });
      return res.rows.map((row) => ({
        id: Number(row.id),
        revision: Number(row.revision),
        actor: String(row.actor),
        at: Number(row.at),
        changes: JSON.parse(String(row.changes_json)) as McpAclChange[],
        acl: JSON.parse(String(row.doc_json)) as McpAclDocument,
      }));
    },

    async recordDenial(denial) {
      const db = await getDb();
      const denialId = await allocateDurableSequenceId(db, "gateway_mcp_access_denials");
      await db.batch(
        [
          {
            sql: `INSERT INTO gateway_mcp_access_denials
                    (id, at, subject, resource, action, reason, decided_by_json)
                  VALUES (?, ?, ?, ?, ?, ?, ?)`,
            args: [
              denialId,
              now(),
              denial.subject,
              denial.resource,
              denial.action,
              denial.reason,
              denial.decidedBy ? JSON.stringify(denial.decidedBy) : null,
            ],
          },
          {
            sql: `DELETE FROM gateway_mcp_access_denials
                  WHERE id <= ? - ?`,
            args: [denialId, MCP_ACCESS_DENIALS_RETENTION],
          },
        ],
        "write",
      );
    },

    async denials({ limit, subject }) {
      const db = await getDb();
      const res = await db.execute(subject
        ? {
            sql: `SELECT at, subject, resource, action, reason, decided_by_json FROM gateway_mcp_access_denials
                  WHERE subject = ? ORDER BY id DESC LIMIT ?`,
            args: [subject, limit],
          }
        : {
            sql: `SELECT at, subject, resource, action, reason, decided_by_json FROM gateway_mcp_access_denials
                  ORDER BY id DESC LIMIT ?`,
            args: [limit],
          });
      return res.rows.map((row) => ({
        at: Number(row.at),
        subject: String(row.subject),
        resource: String(row.resource),
        action: String(row.action) as McpAclAction,
        reason: String(row.reason) as McpAccessDenialReason,
        decidedBy: row.decided_by_json ? JSON.parse(String(row.decided_by_json)) as McpAclDecidedBy : null,
      }));
    },

    async knownAgents(limit) {
      const db = await getDb();
      const res = await db.execute({
        sql: `SELECT i.agent_id, i.name, i.tier, m.metadata_json
              FROM identities_directory_v1 AS i LEFT JOIN identities_metadata_v1 AS m ON m.agent_id = i.agent_id
              ORDER BY i.agent_id LIMIT ?`,
        args: [limit],
      });
      return res.rows.map((row) => {
        const role = roleFromMetadataJson(row.metadata_json);
        return {
          agentId: String(row.agent_id),
          ...(row.name ? { name: String(row.name) } : {}),
          tier: tierFromToken(String(row.tier)),
          ...(role ? { role } : {}),
        };
      });
    },
  };
}

/** `metadata[MCP_ROLE_METADATA_KEY]` as a valid roleId, else undefined. */
function roleFromMetadataJson(json: unknown): string | undefined {
  if (typeof json !== "string") return undefined;
  let metadata: unknown;
  try {
    metadata = JSON.parse(json);
  } catch {
    return undefined;
  }
  if (!metadata || typeof metadata !== "object" || Array.isArray(metadata)) return undefined;
  return normalizeRoleId((metadata as Record<string, unknown>)[MCP_ROLE_METADATA_KEY]);
}

// ── role-change audit ─────────────────────────────────────────────────────────

/** Statement executor shared by a libsql Client and a Transaction. */
export interface SqlExecutor {
  execute(stmt: InStatement): Promise<ResultSet>;
}

function roleLabel(value: unknown): string | null {
  if (value === undefined || value === null) return null;
  return typeof value === "string" ? value : JSON.stringify(value);
}

function asRecord(value: unknown): Record<string, unknown> | undefined {
  return value && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : undefined;
}

interface DaemonRoleChangeEvent {
  actor: string;
  from?: string | null;
  to?: string | null;
  hasFrom: boolean;
  hasTo: boolean;
}

/**
 * Daemon-recorded role-change audit event for this exact metadata revision, if present in
 * `nexusAclAudit.last` or `nexusAclAudit.events`.
 */
function daemonRoleChangeEvent(
  metadata: Record<string, unknown>,
  revision: number,
): DaemonRoleChangeEvent | undefined {
  const audit = asRecord(metadata[AGENT_ACL_AUDIT_METADATA_KEY]);
  if (!audit) return undefined;
  const candidates: Array<Record<string, unknown>> = [];
  const last = asRecord(audit.last);
  if (last) candidates.push(last);
  if (Array.isArray(audit.events)) {
    for (let i = audit.events.length - 1; i >= 0; i -= 1) {
      const ev = asRecord(audit.events[i]);
      if (ev) candidates.push(ev);
    }
  }
  for (const ev of candidates) {
    if ((ev.kind !== "role" && ev.op !== "role") || ev.revision !== revision) continue;
    const actor =
      typeof ev.actorId === "string" && ev.actorId.length > 0
        ? ev.actorId
        : typeof ev.actor === "string" && ev.actor.length > 0
          ? ev.actor
          : undefined;
    if (!actor) continue;
    return {
      actor,
      from: Object.hasOwn(ev, "from") ? roleLabel(ev.from) : undefined,
      to: Object.hasOwn(ev, "to") ? roleLabel(ev.to) : undefined,
      hasFrom: Object.hasOwn(ev, "from"),
      hasTo: Object.hasOwn(ev, "to"),
    };
  }
  return undefined;
}

/**
 * The `gateway_mcp_acl_audit` insert for an agent role change, supporting both pre-commit stale
 * views (`storedRevision < revision`) and post-commit authoritative views (`storedRevision >= revision`,
 * e.g. `api/handlers.ts` after `metadataSet` commits to `nexus.db`), with SQL-level idempotent
 * deduplication so same-revision post-commit and replay produce exactly one audit row.
 */
export async function agentRoleChangeAuditStatement(
  exec: SqlExecutor,
  agentId: string,
  metadata: Record<string, unknown>,
  revision: number,
  at: number,
  fallbackActor?: string,
): Promise<InStatement | null> {
  const stored = await exec.execute({
    sql: "SELECT metadata_json, revision FROM identities_metadata_v1 WHERE agent_id = ? LIMIT 1",
    args: [agentId],
  });
  const row = stored.rows[0];
  const storedRevision = row ? Number(row.revision ?? 0) : -1;
  const daemonEvent = daemonRoleChangeEvent(metadata, revision);

  let from: string | null;
  let to: string | null;
  if (daemonEvent) {
    // Always prefer the daemon's authoritative `nexusAclAudit` `{ from, to }` for this exact
    // revision so a stale view (e.g. `worker` at rev 1 while daemon recorded `lead -> reviewer`
    // at rev 3) produces the exact same transition as post-commit / caught-up replay.
    from = daemonEvent.hasFrom ? (daemonEvent.from ?? null) : null;
    to = daemonEvent.hasTo ? (daemonEvent.to ?? null) : roleLabel(metadata[MCP_ROLE_METADATA_KEY]);
    if (from === to) return null;
  } else {
    if (row && storedRevision >= revision) return null;
    if (!row) return null;
    let before: Record<string, unknown> = {};
    try {
      before = asRecord(JSON.parse(String(row.metadata_json))) ?? {};
    } catch {
      before = {};
    }
    from = roleLabel(before[MCP_ROLE_METADATA_KEY]);
    to = roleLabel(metadata[MCP_ROLE_METADATA_KEY]);
    if (from === to) return null;
  }

  const change: McpAclChange = { op: "role", agentId, role: { from, to }, metadataRevision: revision };
  const changesJson = JSON.stringify([change]);
  const auditId = await allocateDurableSequenceId(exec, "gateway_mcp_acl_audit");
  return {
    sql: `INSERT INTO gateway_mcp_acl_audit (id, revision, actor, at, doc_json, changes_json)
          SELECT ?,
                 COALESCE((SELECT revision FROM gateway_mcp_acl WHERE id = 1), 0),
                 ?, ?,
                 COALESCE((SELECT doc_json FROM gateway_mcp_acl WHERE id = 1), ?), ?
          WHERE NOT EXISTS (
            SELECT 1 FROM gateway_mcp_acl_audit
            WHERE json_extract(changes_json, '$[0].op') = 'role'
              AND json_extract(changes_json, '$[0].agentId') = ?
              AND json_extract(changes_json, '$[0].metadataRevision') = ?
          )`,
    args: [
      auditId,
      daemonEvent?.actor ?? fallbackActor ?? "unknown",
      at,
      JSON.stringify(DEFAULT_MCP_ACL),
      changesJson,
      agentId,
      revision,
    ],
  };
}

/**
 * Adapter-safe standalone role-change audit recorder for post-commit (`api/handlers.ts`) and
 * projection replay (`projection/apply.ts`) callers. Executes outside any buffered write
 * transaction so `allocateDurableSequenceId` never interleaves a `SELECT` after buffered writes
 * on `PluginDbClientAdapter`, and deduplicates strictly by `(agentId, metadataRevision)`.
 */
export async function recordAgentRoleChangeAudit(
  db: SqlExecutor,
  agentId: string,
  metadata: Record<string, unknown>,
  revision: number,
  at: number,
  fallbackActor?: string,
): Promise<boolean> {
  const stmt = await agentRoleChangeAuditStatement(db, agentId, metadata, revision, at, fallbackActor);
  if (!stmt) return false;
  const res = await db.execute(stmt);
  return res.rowsAffected === 1;
}

/**
 * Production role resolver: `identities_metadata_v1.metadata_json[MCP_ROLE_METADATA_KEY]` for the
 * caller's stable agent id. Only local agents have a role; anything else resolves to none.
 */
export function createDbMcpRoleResolver(getDb: () => Promise<Client> | Client): McpRoleResolver {
  return async (caller) => {
    if (!caller.agentId || !isLocalAgent(mcpAclFactsFor(caller))) return undefined;
    const db = await getDb();
    const res = await db.execute({
      sql: "SELECT metadata_json FROM identities_metadata_v1 WHERE agent_id = ? LIMIT 1",
      args: [caller.agentId],
    });
    return roleFromMetadataJson(res.rows[0]?.metadata_json);
  };
}
