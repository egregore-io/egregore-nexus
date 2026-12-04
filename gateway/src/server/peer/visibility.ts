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
  if (!value) return invalid();
  if (/^[,;|]|[,;|]$/u.test(value) || /[,;|]\s*[,;|]/u.test(value)) return invalid();
  const tokens = value.split(/[,;\s|]+/u).filter(Boolean);
  if (!tokens.length || tokens.length > MAX_SELECTORS || tokens.some(token => !selector(token))) return invalid();

  const ids = new Set(agents.map(agent => agent.agentId).filter(immutableId));
  const names = new Map<string, Set<string>>();
  for (const agent of agents) {
    if (!immutableId(agent.agentId)) continue;
    const matches = names.get(agent.name) ?? new Set<string>();
    matches.add(agent.agentId);
    names.set(agent.name, matches);
  }
  const selected = new Set<string>();
  const groupNames = new Set<string>();
  for (const token of tokens) {
    if (ids.has(token)) { selected.add(token); continue; }
    const matches = names.get(token);
    if (matches) {
      if (matches.size !== 1) return invalid();
      selected.add(matches.values().next().value!);
    } else groupNames.add(token);
  }
  if (groupNames.size > MAX_GROUPS) return invalid();
  const resolved = await groups([...groupNames], resolveGroup);
  if (resolved.some(result => result.status === "rejected" || !result.value.exists)) return invalid();
  return selection(selected, groupNames);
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
