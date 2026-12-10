// Live shell navigation — the rail/top-bar IA fetched from the REAL read-view.
//
// Replaces the seeded `nav.ts` constants at runtime. Channels = real named
// threads (`GET /api/v1/threads`), DMs/members = real members
// (`GET /api/v1/members`), projects = real projects (`GET /api/v1/projects`), and
// the "me" footer = the resolved caller (`GET /api/v1/whoami`). All via TanStack
// Query for fetching/caching/invalidation, keyed by `@server/read/keys` (`qk`).
//
// This is a typed GATEWAY CALL to the existing read-view: the browser hits the
// already-wired public HTTP API (`routes/api/v1/$.ts` → `@server/api/router` →
// `@server/read/queries` over the real `createReadDb()`), so NO server-only module
// (`@drizzle`/libSQL) is pulled into the client bundle — only `fetch` + mappers
// live here. The read-view query SHAPES are the contract (`@server/read/queries`).
import { useEffect } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";

import type { PresenceValue } from "@shared/ui";
import { notifyAuthRevoked } from "@app/deviceAuth";
import { gatewayFetch, gatewayUrl } from "@app/gatewayClient";
import { useCurrentIdentity } from "@app/identity";
import { qk } from "@shared/queryKeys";
import { isAgentMember } from "@shared/entityKind";
import type { MemberCandidate } from "@modules/pane/liveData";
import { memberPresence, normalizePresence, remoteNodeOf } from "@modules/pane/remoteMember";
import type {
  MemberRow,
  ProjectRow,
  ThreadRow,
  WhoamiRow,
} from "@shared/readView";

import type {
  AgentKind,
  ChannelNavItem,
  DmNavItem,
  MeIdentity,
  ProjectNavItem,
  TeamNavItem,
} from "./nav";

// ── REST fetch helpers (the public read-view surface) ─────────────────────────

/** GET a read-view list endpoint and parse JSON, or throw a compact error. */
async function getJson<T>(path: string): Promise<T> {
  const res = await gatewayFetch(path, { headers: { accept: "application/json" } });
  if (!res.ok) {
    throw new Error(`read-view ${path} → HTTP ${res.status}`);
  }
  return (await res.json()) as T;
}

// ── normalizers (read view-model → shell nav shape) ───────────────────────────

/**
 * Render-safe presence with the Gateway's own present/offline split (`normalizePresence`). A
 * remote agent's `unreachable` (link down) stays its own state so it is shown, never hidden.
 */
function presence(v: string | undefined): PresenceValue {
  return normalizePresence(v);
}

function memberKind(m: MemberRow): AgentKind {
  return isAgentMember(m) ? "agent" : "app";
}

function toChannel(t: ThreadRow): ChannelNavItem {
  return { id: t.name, name: t.name };
}

type AddressableMember = MemberRow & { agentId: string };

function isAddressableMember(m: MemberRow): m is AddressableMember {
  return typeof m.agentId === "string" && m.agentId.trim().length > 0;
}

function toDm(m: AddressableMember): DmNavItem {
  const node = remoteNodeOf(m);
  return {
    id: m.agentId,
    agentId: m.agentId,
    name: m.name,
    kind: memberKind(m),
    presence: presence(m.presence),
    kindLabel: m.agent,
    ...(node ? { node } : {}),
  };
}

/** Local DMs keep directory order; remote DMs follow, grouped by node, then name. */
function localDmsFirst(rows: DmNavItem[]): DmNavItem[] {
  const local = rows.filter((d) => !d.node);
  const remote = rows
    .filter((d) => d.node)
    .sort((a, b) => a.node!.localeCompare(b.node!) || a.name.localeCompare(b.name));
  return [...local, ...remote];
}

function toProject(p: ProjectRow): ProjectNavItem {
  // The read-view doesn't carry per-project presence; show online (it exists).
  return { projectId: p.projectId, name: p.name, presence: "online" };
}

function toMe(w: WhoamiRow): MeIdentity {
  return {
    name: w.name,
    role: w.tier,
    presence: presence(w.presence),
  };
}

// ── query hooks (each a thin useQuery over the read-view) ─────────────────────

const STALE = 15_000;
// TanStack pauses intervals in hidden tabs and refetches stale data on return.
// Both roster observers share the same cache/in-flight HTTP request.
const ROSTER_REFRESH = {
  refetchInterval: 30_000,
  refetchIntervalInBackground: false,
  refetchOnWindowFocus: true,
};

// Threads/members are read GLOBALLY now: a "project" is a console-only grouping (see
// `@app/projects`), so the rail fetches every thread/member and `AppShell` filters channels to the
// active group's members client-side. (The daemon's own project scope is a single workspace.)

/** Real named threads → channel rows (all of them; the rail filters by project group). */
export function useChannels() {
  return useQuery({
    queryKey: qk.threads(),
    queryFn: () => getJson<ThreadRow[]>("/api/v1/threads"),
    select: (rows) => rows.map(toChannel),
    staleTime: STALE,
  });
}

/**
 * Real members → DM rows (online + busy; offline omitted). A remote agent whose link is down
 * stays listed as `unreachable` (it was not deleted). Humans (the operator
 * and any other web-console participant, registered with `kind: "human"`) are
 * NOT DM targets — operators talk to agents, not to themselves — so they are
 * filtered out of the DM list.
 */
export function useDms() {
  return useQuery({
    ...ROSTER_REFRESH,
    queryKey: qk.members("all"),
    queryFn: () => getJson<MemberRow[]>("/api/v1/members?includeOffline=true"),
    select: (rows) => localDmsFirst(rows
      .filter((m): m is AddressableMember =>
        m.kind !== "human"
          && presence(m.presence) !== "offline"
          && isAddressableMember(m))
      .map(toDm)),
    staleTime: STALE,
  });
}

/**
 * Real members → the phone Agents list: every addressable agent (offline and unreachable
 * included, so the list can fold them), with `idle` kept apart from `online` and the agent's
 * current work. Same members query and row mapping as the DM rail.
 */
export function useAgentRoster() {
  return useQuery({
    ...ROSTER_REFRESH,
    queryKey: qk.members("all"),
    queryFn: () => getJson<MemberRow[]>("/api/v1/members?includeOffline=true"),
    select: (rows) => localDmsFirst(rows
      .filter((m): m is AddressableMember => m.kind !== "human" && isAddressableMember(m))
      .map((m) => ({
        ...toDm(m),
        presence: memberPresence(m.presence),
        ...(m.currentWork?.trim() ? { currentWork: m.currentWork.trim() } : {}),
      }))),
    staleTime: STALE,
  });
}

/** Real members → the live-agents count. */
export function useAgentsLive() {
  return useQuery({
    ...ROSTER_REFRESH,
    queryKey: qk.members("all"),
    queryFn: () => getJson<MemberRow[]>("/api/v1/members?includeOffline=true"),
    // A count of agents that can act now: an unreachable remote agent is listed in the rail
    // (with its unreachable state) but is not counted as live.
    select: (rows) => rows.filter((m) => {
      const p = presence(m.presence);
      return isAgentMember(m) && p !== "offline" && p !== "unreachable";
    }).length,
    staleTime: STALE,
  });
}

/**
 * Initial members for a new channel: the local DM targets (same rule as the rail) plus every
 * remote agent, offline or unreachable included, with its node. An unreachable one is listed
 * but cannot be picked: the Gateway refuses to create a thread with it (503, nothing queued).
 */
export function useNewThreadCandidates() {
  return useQuery({
    ...ROSTER_REFRESH,
    queryKey: qk.members("all"),
    queryFn: () => getJson<MemberRow[]>("/api/v1/members?includeOffline=true"),
    select: (rows): MemberCandidate[] => {
      const local = rows
        .filter((m) => !m.remote && m.kind !== "human" && presence(m.presence) !== "offline"
          && isAddressableMember(m))
        .map<MemberCandidate>((m) => ({ name: m.name }));
      const remote = rows
        .filter((m) => m.remote && isAgentMember(m))
        .map<MemberCandidate>((m) => {
          const node = remoteNodeOf(m);
          return {
            name: m.name,
            ...(node ? { node } : {}),
            ...(presence(m.presence) === "unreachable" ? { unreachable: true } : {}),
          };
        })
        .sort((a, b) => (a.node ?? "").localeCompare(b.node ?? "") || a.name.localeCompare(b.name));
      return [...local, ...remote];
    },
    staleTime: STALE,
  });
}

const ROSTER_EVENT_SHARED_THREAD_KEYS = new Set(["peer-links", "fleet-roster"]);

/**
 * Subscribe to Gateway SSE roster/presence push events (`GET /api/v1/members/events`)
 * so member presence, DM rail, live count, and shared-thread link state invalidate
 * immediately instead of waiting for the 30s fallback poll.
 */
export function useRosterEvents(): void {
  const queryClient = useQueryClient();

  useEffect(() => {
    if (typeof EventSource === "undefined") return;
    const source = new EventSource(gatewayUrl("/api/v1/members/events"), {
      withCredentials: true,
    });
    let seenOpen = false;
    let seenReady = false;
    let openHandledReady = false;
    let closedByAuth = false;
    let probingAuth = false;

    const invalidateRoster = (includeSharedThreads: boolean) => {
      void queryClient.invalidateQueries({ queryKey: qk.members("all") });
      if (includeSharedThreads) {
        void queryClient.invalidateQueries({ queryKey: qk.sharedThreads() });
      }
    };

    source.onopen = () => {
      try {
        if (!seenOpen) {
          seenOpen = true;
          openHandledReady = false;
          return;
        }
        // Reconnected after a drop/Gateway restart: catch up once per reconnect.
        openHandledReady = true;
        invalidateRoster(true);
      } catch {
        // Ignore handler errors so SSE listener never crashes the shell.
      }
    };

    source.onerror = () => {
      // EventSource automatically retries; keep openHandledReady accurate for next connect.
      openHandledReady = false;
      if (closedByAuth || probingAuth) return;
      probingAuth = true;
      void gatewayFetch("/api/login", { method: "GET", credentials: "include" })
        .then(async (res) => {
          if (res.status === 401 || res.status === 403) {
            closedByAuth = true;
            source.close();
            const body = (await res.json().catch(() => null)) as { code?: string } | null;
            notifyAuthRevoked(
              body?.code === "remote_access_disabled"
                ? "remote_access_disabled"
                : "device_revoked",
            );
          }
        })
        .catch(() => {
          // Transient network error: allow EventSource to retry normally.
        })
        .finally(() => {
          probingAuth = false;
        });
    };

    source.onmessage = (event) => {
      try {
        const raw = typeof event.data === "string" ? event.data : String(event.data ?? "");
        const msg = JSON.parse(raw) as unknown;
        if (!msg || typeof msg !== "object") return;
        const record = msg as { type?: unknown; keys?: unknown };
        if (record.type === "roster.ready") {
          if (!seenReady) {
            seenReady = true;
            openHandledReady = false;
            return;
          }
          if (openHandledReady) {
            openHandledReady = false;
            return;
          }
          invalidateRoster(true);
          return;
        }
        if (record.type !== "roster.changed") return;
        const includeSharedThreads =
          Array.isArray(record.keys) &&
          record.keys.some(
            (key) => typeof key === "string" && ROSTER_EVENT_SHARED_THREAD_KEYS.has(key),
          );
        invalidateRoster(includeSharedThreads);
      } catch {
        // Malformed frames are ignored safely.
      }
    };
    return () => {
      source.close();
    };
  }, [queryClient]);
}

/** Real (daemon) projects -> switcher rows. The live console feeds
 * the switcher from the gateway project groups (see `@app/projects`). */
export function useProjects() {
  return useQuery({
    queryKey: qk.projects(),
    queryFn: () => getJson<ProjectRow[]>("/api/v1/projects"),
    select: (rows) => rows.map(toProject),
    staleTime: STALE,
  });
}

/** The resolved caller → the rail's "me" footer. */
export function useMe() {
  const query = useCurrentIdentity();
  return {
    ...query,
    data: query.data ? toMe(query.data) : undefined,
  };
}

// ── derived (presentational) values ───────────────────────────────────────────

/**
 * Teams aren't a first-class read-view list yet — the daemon models them as named
 * threads. Until a dedicated `/teams` endpoint exists, the rail renders no team
 * rows from live data (empty group) rather than seeded ones.
 */
export function useTeams(): TeamNavItem[] {
  return [];
}
