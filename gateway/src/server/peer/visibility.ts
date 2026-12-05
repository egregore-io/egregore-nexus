import { callDaemonQuery } from "../daemon/ipc";
import type { PeerAgentSnapshot } from "./protocol";
import type { PeerVisibility } from "./store";

export interface PeerVisibilityGroup {
  exists: boolean;
  agentIds: string[];
}
export type PeerVisibilityGroupResolver = (group: string) => Promise<PeerVisibilityGroup>;

export class InvalidVisibility extends Error {
  readonly code = "invalid_visibility";
  readonly status = 400;
  constructor() {
    super("Invalid visibility: use all, none, or exact local agent IDs/names and existing Nexus groups (up to 512 selectors and 32 groups).");
    this.name = "InvalidVisibility";
  }
}

const MAX_SELECTORS = 512;
const MAX_GROUPS = 32;
const GROUP_BATCH = 4;
const MAX_RAW_BYTES = 16_384;
const controls = /[\u0000-\u001f\u007f-\u009f]/u;

function invalid(): never { throw new InvalidVisibility(); }

function selector(value: unknown): value is string {
  return typeof value === "string" && value.length > 0 && Buffer.byteLength(value) <= 128
    && !/[\s,;|@]/u.test(value) && !controls.test(value);
}

function immutableId(value: unknown): value is string {
  return typeof value === "string" && value.length > 0 && Buffer.byteLength(value) <= 256
    && !/\s/u.test(value) && !controls.test(value);
}

function groupResult(raw: unknown): PeerVisibilityGroup {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return invalid();
  const result = raw as Partial<PeerVisibilityGroup>;
  if (typeof result.exists !== "boolean" || !Array.isArray(result.agentIds)
    || result.agentIds.length > MAX_SELECTORS || result.agentIds.some(id => !immutableId(id))) return invalid();
  return { exists: result.exists, agentIds: result.exists ? [...new Set(result.agentIds)].sort() : [] };
}

/** Read the existing Core admin-group substrate, never MCP groups or a peer-owned ACL. */
export async function resolvePeerVisibilityGroup(group: string): Promise<PeerVisibilityGroup> {
  if (!selector(group)) return invalid();
  try {
    const result = await callDaemonQuery<unknown>("local.peerVisibility.resolveGroup", { group }, {
      name: "operator", project: "default", sessionId: "local-operator", runtimeId: "local-operator",
      kind: "human", locality: "local", tier: "admin",
    }, { timeoutMs: 1000, signal: AbortSignal.timeout(1000) });
    return groupResult(result);
  } catch { return invalid(); }
}

/** At most four active group queries, with no queue larger than 32 distinct group selectors. */
async function groups(
  names: readonly string[], resolveGroup: PeerVisibilityGroupResolver,
): Promise<Array<PromiseSettledResult<PeerVisibilityGroup>>> {
  const results: Array<PromiseSettledResult<PeerVisibilityGroup>> = [];
  for (let offset = 0; offset < names.length; offset += GROUP_BATCH) {
    results.push(...await Promise.allSettled(names.slice(offset, offset + GROUP_BATCH).map(async name =>
      groupResult(await resolveGroup(name)))));
  }
  return results;
}

function selection(agentIds: Iterable<string>, groupNames: Iterable<string>): PeerVisibility {
  return Object.freeze({ mode: "selected", agentIds: Object.freeze([...new Set(agentIds)].sort()) as unknown as string[],
    groups: Object.freeze([...new Set(groupNames)].sort()) as unknown as string[] });
}

/** Resolve immutable local identities now; preserve existing group names for dynamic export. */
export async function resolveVisibilitySelection(
  raw: string | undefined,
  agents: readonly PeerAgentSnapshot[],
  resolveGroup: PeerVisibilityGroupResolver = resolvePeerVisibilityGroup,
): Promise<PeerVisibility> {
  if (raw === undefined) return { mode: "all", agentIds: [] };
  if (typeof raw !== "string" || Buffer.byteLength(raw) > MAX_RAW_BYTES) return invalid();
  const value = raw.trim();
  if (value === "all" || value === "none") return { mode: value, agentIds: [] };
  const { agentIds, unmatched } = matchAgents(selectorTokens(value), agents);
  await requireGroups(unmatched, resolveGroup);
  return selection(agentIds, unmatched);
}

/** Split a delimited selector list; `all` and `none` are left to the caller. */
function selectorTokens(value: string): string[] {
  if (!value) return invalid();
  if (/^[,;|]|[,;|]$/u.test(value) || /[,;|]\s*[,;|]/u.test(value)) return invalid();
  const tokens = value.split(/[,;\s|]+/u).filter(Boolean);
  if (!tokens.length || tokens.length > MAX_SELECTORS || tokens.some(token => !selector(token))) return invalid();
  return tokens;
}

/** Exact agent IDs, then unique agent names; everything else is returned unmatched. */
function matchAgents(tokens: readonly string[], agents: readonly PeerAgentSnapshot[]): { agentIds: Set<string>; unmatched: Set<string> } {
  const ids = new Set(agents.map(agent => agent.agentId).filter(immutableId));
  const names = new Map<string, Set<string>>();
  for (const agent of agents) {
    if (!immutableId(agent.agentId)) continue;
    const matches = names.get(agent.name) ?? new Set<string>();
    matches.add(agent.agentId);
    names.set(agent.name, matches);
  }
  const agentIds = new Set<string>();
  const unmatched = new Set<string>();
  for (const token of tokens) {
    if (ids.has(token)) { agentIds.add(token); continue; }
    const matches = names.get(token);
    if (matches) {
      if (matches.size !== 1) return invalid();
      agentIds.add(matches.values().next().value!);
    } else unmatched.add(token);
  }
  return { agentIds, unmatched };
}

async function requireGroups(names: ReadonlySet<string>, resolveGroup: PeerVisibilityGroupResolver): Promise<void> {
  if (names.size > MAX_GROUPS) return invalid();
  const resolved = await groups([...names], resolveGroup);
  if (resolved.some(result => result.status === "rejected" || !result.value.exists)) return invalid();
}

/** Refused: the stored model cannot express "all except", and a snapshot would stop sharing new agents. */
export class VisibilityIsAll extends Error {
  readonly code = "visibility_is_all";
  readonly status = 409;
  constructor(node: string) {
    super(`Visibility for ${node} is 'all'; set an explicit list first (nexus link visibility ${node} <list>), then remove from it.`);
    this.name = "VisibilityIsAll";
  }
}

export interface VisibilityDelta {
  add: { agentIds: string[]; groups: string[] };
  /** Agent IDs resolved now, plus literal selectors matched against stored agent IDs and groups. */
  remove: { agentIds: string[]; literals: string[] };
}

export type VisibilityEntry =
  | { kind: "agent"; agentId: string; name?: string }
  | { kind: "group"; group: string }
  /** A removal that matched no current agent, stored agent ID or stored group. */
  | { kind: "selector"; selector: string };

export interface VisibilityDeltaResult {
  next: PeerVisibility;
  added: VisibilityEntry[];
  removed: VisibilityEntry[];
  unchanged: VisibilityEntry[];
}

/**
 * Resolve --add/--remove selectors. Added groups must exist; removals may name groups or agents
 * that no longer exist so stale entries can still be cleaned up. A selector in both lists is invalid.
 */
export async function resolveVisibilityDelta(
  rawAdd: string | undefined,
  rawRemove: string | undefined,
  agents: readonly PeerAgentSnapshot[],
  resolveGroup: PeerVisibilityGroupResolver = resolvePeerVisibilityGroup,
): Promise<VisibilityDelta> {
  if (rawAdd === undefined && rawRemove === undefined) return invalid();
  const parse = (raw: string | undefined): string[] => {
    if (raw === undefined) return [];
    if (typeof raw !== "string" || Buffer.byteLength(raw) > MAX_RAW_BYTES) return invalid();
    const tokens = selectorTokens(raw.trim());
    if (tokens.some(token => token === "all" || token === "none")) return invalid();
    return tokens;
  };
  const addTokens = parse(rawAdd);
  const removeTokens = parse(rawRemove);
  if (addTokens.length + removeTokens.length > MAX_SELECTORS) return invalid();
  if (addTokens.some(token => removeTokens.includes(token))) return invalid();
  const add = matchAgents(addTokens, agents);
  await requireGroups(add.unmatched, resolveGroup);
  const remove = matchAgents(removeTokens, agents);
  if ([...add.agentIds].some(id => remove.agentIds.has(id))) return invalid();
  return {
    add: { agentIds: [...add.agentIds].sort(), groups: [...add.unmatched].sort() },
    remove: { agentIds: [...remove.agentIds].sort(), literals: [...remove.unmatched].sort() },
  };
}

/** Apply a delta to the stored visibility. Pure, so the store can run it inside one write transaction. */
export function applyVisibilityDelta(current: PeerVisibility, delta: VisibilityDelta, node: string): VisibilityDeltaResult {
  const added: VisibilityEntry[] = [];
  const removed: VisibilityEntry[] = [];
  const unchanged: VisibilityEntry[] = [];
  const removing = delta.remove.agentIds.length + delta.remove.literals.length > 0;
  if (current.mode === "all") {
    if (removing) throw new VisibilityIsAll(node);
    for (const agentId of delta.add.agentIds) unchanged.push({ kind: "agent", agentId });
    for (const group of delta.add.groups) unchanged.push({ kind: "group", group });
    return { next: current, added, removed, unchanged };
  }
  const agentIds = new Set(current.mode === "selected" ? current.agentIds : []);
  const groupNames = new Set(current.mode === "selected" ? current.groups ?? [] : []);
  for (const agentId of delta.add.agentIds) {
    (agentIds.has(agentId) ? unchanged : added).push({ kind: "agent", agentId });
    agentIds.add(agentId);
  }
  for (const group of delta.add.groups) {
    (groupNames.has(group) ? unchanged : added).push({ kind: "group", group });
    groupNames.add(group);
  }
  for (const agentId of delta.remove.agentIds) {
    (agentIds.delete(agentId) ? removed : unchanged).push({ kind: "agent", agentId });
  }
  for (const literal of delta.remove.literals) {
    if (agentIds.delete(literal)) removed.push({ kind: "agent", agentId: literal });
    else if (groupNames.delete(literal)) removed.push({ kind: "group", group: literal });
    else unchanged.push({ kind: "selector", selector: literal });
  }
  if (agentIds.size + groupNames.size > MAX_SELECTORS || groupNames.size > MAX_GROUPS) return invalid();
  if (!added.length && !removed.length) return { next: current, added, removed, unchanged };
  const next = agentIds.size + groupNames.size === 0 ? { mode: "none" as const, agentIds: [] } : selection(agentIds, groupNames);
  return { next, added, removed, unchanged };
}

/** Project the current local roster; failed/missing groups contribute no exported identities. */
export async function filterVisiblePeerAgents(
  visibility: PeerVisibility,
  agents: readonly PeerAgentSnapshot[],
  resolveGroup: PeerVisibilityGroupResolver = resolvePeerVisibilityGroup,
): Promise<PeerAgentSnapshot[]> {
  if (visibility.mode === "all") return [...agents];
  if (visibility.mode === "none") return [];
  if (visibility.mode !== "selected" || !Array.isArray(visibility.agentIds)) return [];
  const selected = new Set(visibility.agentIds.slice(0, MAX_SELECTORS).filter(immutableId));
  const localIds = new Set(agents.map(agent => agent.agentId));
  const groupNames = [...new Set(Array.isArray(visibility.groups) ? visibility.groups.filter(selector) : [])];
  if (groupNames.length <= MAX_GROUPS) {
    for (const result of await groups(groupNames, resolveGroup)) {
      if (result.status === "fulfilled" && result.value.exists) {
        for (const id of result.value.agentIds) if (localIds.has(id)) selected.add(id);
      }
    }
  }
  return agents.filter(agent => selected.has(agent.agentId));
}
