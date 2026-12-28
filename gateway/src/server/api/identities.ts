// The identity directory: `GET /identities`, `GET /identities/resolve`, and the translation of a
// route back into a send target.
//
// The daemon is asked for this computer's identities; the peer tables hold what linked computers
// already share. Nothing is sent to another computer. A lookup never prefers one match.
import type { Client } from "@libsql/client";

import {
  NameKind,
  NameNotCheckedReason,
  NameResolutionStatus,
  type IdentityList,
  type LocalIdentityList,
  type LocalNameMatch,
  type LocalNameMatches,
  type NameNode,
  type NameNotChecked,
  type NameResolution,
  type NameRoute,
  type SendTarget,
} from "@shared/types/contracts.gen";
import { resolveLocalNodeName } from "@server/peer/manager";
import { parseQualifiedRemoteAddress } from "@server/peer/protocol";
import { gatewayPeerLinkManager } from "@server/peer/registry";
import {
  getPeerLinkByLinkId,
  listPeerLinks,
  listPeerSharedThreads,
  listProjectedRemoteAgents,
  type PeerLinkRow,
} from "@server/peer/store";

import { fail, GatewayError, ok, ValidationError, type ApiDeps, type Handler } from "./http";

const KINDS = new Set<string>(Object.values(NameKind));
const DAEMON_NOT_FOUND = -32003;
const DAEMON_CONFLICT = -32012;

interface Lookup {
  value: string;
  /** Compare IDs only; a name of the same spelling does not count. */
  idOnly: boolean;
  kind?: NameKind;
}

interface LinkedMatch {
  route: NameRoute;
  byId: boolean;
}

export const getIdentities: Handler = async ({ deps, req }) => {
  if (!mayReadDirectory(req.caller)) return refused();
  const kind = kindParam(req.query.kind);
  const local = localNode(deps);
  const { here, links } = await scope(deps, local, req.query.node);
  const identities: NameRoute[] = [];
  if (here) {
    const found = await daemon<LocalIdentityList>(deps, "identities.list", { kind }, req.caller);
    identities.push(...found.identities.map((match) => ({ ...match, node: local })));
  }
  const notChecked: NameNotChecked[] = [];
  for (const link of links) {
    identities.push(...(await sharedIdentities(deps, link, kind)).map(({ route }) => route));
    if (!reachable(link) && mayShare(kind)) {
      notChecked.push({ ...linkedNode(link), reason: NameNotCheckedReason.Unreachable });
    }
  }
  return ok({ identities, notChecked } satisfies IdentityList);
};

export const resolveIdentity: Handler = async ({ deps, req }) => {
  if (!mayReadDirectory(req.caller)) return refused();
  const { name, id, subject } = req.query;
  if ([name, id, subject].filter((value) => value !== undefined).length !== 1) {
    throw new ValidationError("give exactly one of name, id and subject");
  }
  const kind = kindParam(req.query.kind);
  const local = localNode(deps);

  if (subject !== undefined) {
    if ((subject !== "caller" && subject !== "operator") || kind || req.query.node) {
      throw new ValidationError("subject is caller or operator, without kind or node");
    }
    try {
      const { matches } = await daemon<LocalNameMatches>(
        deps, "identities.resolve", { subject }, req.caller,
      );
      return ok(answer([toRoute(matches[0]!, local)], []));
    } catch (error) {
      const code = daemonCode(error);
      if (code !== DAEMON_NOT_FOUND && code !== DAEMON_CONFLICT) throw error;
      const reason = code === DAEMON_CONFLICT ? "ambiguous" : "missing";
      return fail(
        code === DAEMON_CONFLICT ? 409 : 404,
        error instanceof Error ? error.message : `${subject} identity ${reason}`,
        `${subject}_identity_${reason}`,
      );
    }
  }

  const lookup: Lookup = { value: (id ?? name)!, idOnly: id !== undefined, ...(kind ? { kind } : {}) };
  let node = req.query.node;
  let area = await scope(deps, local, node);
  if (!node && !lookup.idOnly) {
    const qualified = parseQualifiedRemoteAddress(lookup.value);
    if (qualified) {
      const named = await scope(deps, local, qualified.node);
      if (named.here || named.links.length > 0) {
        area = named;
        node = qualified.node;
        lookup.value = qualified.name;
      }
    }
  }

  const matches: NameRoute[] = [];
  if (area.here) {
    const params = { [lookup.idOnly ? "id" : "name"]: lookup.value, kind };
    const found = await daemon<LocalNameMatches>(deps, "identities.resolve", params, req.caller);
    matches.push(...found.matches.map((match) => toRoute(match, local)));
    // An ID of this computer cannot be claimed by what a linked computer says about itself.
    if (found.exactId) return ok(answer(matches, []));
  }
  const notChecked: NameNotChecked[] = [];
  for (const link of area.links) {
    const wanted = lookup.value.toLowerCase();
    for (const { route, byId } of await sharedIdentities(deps, link, kind, lookup)) {
      // A thread shared with a linked computer is the thread here; its copy there counts only
      // when that computer is named.
      if (route.kind === NameKind.Thread && !node && !byId) continue;
      matches.push(route);
    }
    if (!reachable(link) && mayShare(kind)) {
      notChecked.push({ ...linkedNode(link), reason: NameNotCheckedReason.Unreachable });
    }
    const mayBeOwner = !lookup.idOnly
      && (kind === undefined || kind === NameKind.Person)
      && (link.ownerName?.trim().toLowerCase() === wanted || (Boolean(node) && wanted === "operator"));
    if (mayBeOwner) {
      notChecked.push({ ...linkedNode(link), reason: NameNotCheckedReason.PersonIdNotShared });
    }
  }
  return ok(answer(matches, notChecked));
};

function answer(matches: NameRoute[], notChecked: NameNotChecked[]): NameResolution {
  const [route] = matches;
  if (!route) return { status: NameResolutionStatus.NotFound, notChecked };
  // One match does not settle it when the same computer's owner may carry the name as well.
  const ownerInDoubt = notChecked.some((node) =>
    node.reason === NameNotCheckedReason.PersonIdNotShared && !route.node.local && node.id === route.node.id);
  return matches.length === 1 && !ownerInDoubt
    ? { status: NameResolutionStatus.Found, route, notChecked }
    : { status: NameResolutionStatus.Ambiguous, choices: matches, notChecked };
}

/** What one link already shares: agents of its roster and threads shared with it. */
async function sharedIdentities(
  deps: ApiDeps,
  link: PeerLinkRow,
  kind: NameKind | undefined,
  lookup?: Lookup,
): Promise<LinkedMatch[]> {
  const db = await deps.canonicalDb!();
  const node = linkedNode(link);
  const out: LinkedMatch[] = [];
  const add = (id: string, routeKind: NameKind, name: string) => {
    const byId = lookup?.value === id;
    const byName = !lookup?.idOnly && lookup?.value.toLowerCase() === name.toLowerCase();
    if (!lookup || byId || byName) out.push({ route: { id, kind: routeKind, name, node }, byId });
  };
  if (kind === undefined || kind === NameKind.Agent) {
    for (const agent of await sharedAgents(db, link)) {
      add(agent.agentId, NameKind.Agent, agent.remoteName);
    }
  }
  if (kind === undefined || kind === NameKind.Thread) {
    for (const thread of await listPeerSharedThreads(db, link.node)) {
      if (thread.remoteThreadId) add(thread.remoteThreadId, NameKind.Thread, thread.threadName);
    }
  }
  return out;
}

/** The roster of one link. It carries agents; a person's ID in it was not shared on purpose. */
async function sharedAgents(db: Client, link: PeerLinkRow) {
  return (await listProjectedRemoteAgents(db, { node: link.node }))
    .filter((agent) => !agent.agentId.startsWith("h_"));
}

// ── sending to a route ─────────────────────────────────────────────────────────

export interface RouteTarget {
  verb: "route";
  kind: `${NameKind}`;
  id: string;
  nodeId?: string;
}

/** The computer a route is pinned to. Its label may change or be reused; these may not. */
export interface LinkedTarget {
  linkId: string;
  nodeId: string;
  /** The thread's own ID over there. */
  threadId?: string;
}

export type ResolvedSend =
  | { to: Exclude<SendTarget, { verb: "reply" }>; expectedThreadId?: string; linked?: LinkedTarget }
  | { group: string };

/** Translate a route into the one existing way to send to it. IDs only; no name is looked up. */
export async function sendTargetForRoute(
  deps: ApiDeps,
  target: RouteTarget,
  caller: Caller,
): Promise<ResolvedSend> {
  const nodeId = target.nodeId?.trim().toLowerCase();
  const isLocal = nodeId === undefined || nodeId === localNode(deps).id;
  if (isLocal) {
    switch (target.kind) {
      case "person":
      case "agent":
        return { to: { verb: "dm", agentId: target.id } };
      case "group":
        return { group: target.id };
      case "topic":
        return { to: { verb: "publish", topic: target.id } };
      case "thread":
        return threadTarget(deps, target.id, caller);
    }
  }
  const db = await requireDb(deps);
  const link = (await approvedLinks(db)).find((row) => row.remoteNodeId === nodeId);
  if (!link) throw new GatewayError(404, "the computer of this route is not linked");
  const linked: LinkedTarget = { linkId: link.linkId, nodeId };
  if (target.kind === "agent") {
    const agent = (await sharedAgents(db, link)).find((row) => row.agentId === target.id);
    if (!agent) throw new GatewayError(404, "recipient not found");
    return { to: { verb: "dm", agentId: agent.agentId, name: agent.qualifiedName }, linked };
  }
  if (target.kind === "thread") {
    const shared = (await listPeerSharedThreads(db, link.node))
      .find((row) => row.remoteThreadId === target.id);
    if (!shared?.threadId) throw new GatewayError(404, "the thread is not shared with this computer");
    return { ...(await threadTarget(deps, shared.threadId, caller)), linked: { ...linked, threadId: target.id } };
  }
  throw new GatewayError(400, `a ${target.kind} on a linked computer cannot be addressed`);
}

async function threadTarget(deps: ApiDeps, threadId: string, caller: Caller) {
  const { matches: [thread] } = await daemon<LocalNameMatches>(
    deps, "identities.resolve", { id: threadId, kind: NameKind.Thread }, caller,
  );
  if (!thread) throw new GatewayError(404, "thread not found");
  // The daemon checks the ID again while it posts, so a rename in between cannot reach another thread.
  return { to: { verb: "post" as const, thread: thread.name }, expectedThreadId: threadId };
}

/** Whether a post to the local copy also reaches exactly this thread on that computer. */
export async function reachesLinkedThread(
  deps: ApiDeps,
  linked: LinkedTarget,
  peers: Record<string, string> | undefined,
): Promise<boolean> {
  const link = await getPeerLinkByLinkId(await requireDb(deps), linked.linkId);
  return link?.remoteNodeId === linked.nodeId && peers?.[link.node] === linked.threadId;
}

// ── helpers ───────────────────────────────────────────────────────────────────

type Caller = Parameters<Handler>[0]["req"]["caller"];

/** Devices, linked computers and guests see only granted resources, not the directory. */
function mayReadDirectory(caller: Caller): boolean {
  return Boolean(caller)
    && !caller!.devicePrincipal
    && !["device", "peer", "peer:owner", "guest"].includes(caller!.access ?? "");
}

function refused() {
  return fail(403, "the identity directory is not available to this caller", "forbidden");
}

async function daemon<T>(deps: ApiDeps, method: string, params: object, caller: Caller): Promise<T> {
  if (!deps.daemonQuery) throw new GatewayError(503, "daemon IPC query is unavailable");
  try {
    return await deps.daemonQuery<T>(method, JSON.parse(JSON.stringify(params)), caller);
  } catch (error) {
    const code = daemonCode(error);
    throw code === undefined || error instanceof GatewayError
      ? error
      : new GatewayError(code, error instanceof Error ? error.message : "daemon query failed");
  }
}

function daemonCode(error: unknown): number | undefined {
  const code = (error as { code?: unknown } | null)?.code;
  return typeof code === "number" ? code : undefined;
}

function kindParam(value: string | undefined): NameKind | undefined {
  if (value === undefined) return undefined;
  if (!KINDS.has(value)) throw new ValidationError(`kind must be one of ${[...KINDS].join(", ")}`);
  return value as NameKind;
}

/** The kinds a link shares at all. */
function mayShare(kind: NameKind | undefined): boolean {
  return kind === undefined || kind === NameKind.Agent || kind === NameKind.Thread;
}

function localNode(deps: ApiDeps): NameNode {
  const manager = deps.peerLinks?.() ?? gatewayPeerLinkManager();
  let id: string | undefined;
  try {
    id = manager?.localNodeId;
  } catch {
    // Without a readable machine identity this computer still resolves its own names.
  }
  return { ...(id ? { id } : {}), name: manager?.localNodeName ?? resolveLocalNodeName(), local: true };
}

const linkedNode = (link: PeerLinkRow): NameNode => ({
  ...(link.remoteNodeId ? { id: link.remoteNodeId } : {}), name: link.node, local: false,
});

const reachable = (link: PeerLinkRow): boolean => link.status === "connected" && link.rosterSynced;

const toRoute = (match: LocalNameMatch, node: NameNode): NameRoute => ({ ...match, node });

async function approvedLinks(db: Client): Promise<PeerLinkRow[]> {
  return (await listPeerLinks(db)).filter((link) => link.approvalState === "approved");
}

/** Which computers a request covers. `node` is a node ID or the label it has here. */
async function scope(
  deps: ApiDeps,
  local: NameNode,
  node: string | undefined,
): Promise<{ here: boolean; links: PeerLinkRow[] }> {
  const links = deps.canonicalDb ? await approvedLinks(await deps.canonicalDb()) : [];
  // Without a node ID an identity over there cannot be told apart safely.
  const identified = links.filter((link) => link.remoteNodeId);
  if (node === undefined) return { here: true, links: identified };
  const wanted = node.trim().toLowerCase();
  if (wanted === local.id || wanted === local.name) return { here: true, links: [] };
  const link = identified.find((row) => row.remoteNodeId === wanted)
    ?? identified.find((row) => row.node === wanted);
  return { here: false, links: link ? [link] : [] };
}

async function requireDb(deps: ApiDeps): Promise<Client> {
  if (!deps.canonicalDb) throw new GatewayError(503, "Gateway history store is unavailable");
  return deps.canonicalDb();
}
