// Live read-view data for the pane surfaces (Pub feed, Admin agents, the
// context panels, and the conversation headers). Replaces the deleted seeded
// `seed.ts` tables: every row here comes from the REAL public read-view over
// TanStack Query — the same typed gateway calls the shell nav uses
// (`routes/api/v1/$.ts` → `@server/api/router` → `@server/read/queries`). No
// server-only module is pulled into the client bundle; only `fetch` + mappers
// live here. When a source is empty the hooks return `[]` — callers render an
// honest empty state, never a placeholder.
import { useMutation, useQueries, useQuery, useQueryClient } from "@tanstack/react-query";

import type {
  Source,
  SourceListResponse,
  SourceRegisterResponse,
  SourceTokenResponse,
} from "@shared/types/contracts.gen";

import type { Face, PresenceValue } from "@shared/ui";
import { gatewayFetch } from "@app/gatewayClient";
import { qk } from "@shared/queryKeys";
import { isAgentMember } from "@shared/entityKind";
import type {
  DeviceScope,
  DevicesOverviewDto,
  IssuedEnrollmentDto,
  MemberRow,
  NotificationRow,
  RemoteAccessPolicyDto,
  RemoteDeviceResourcesDto,
  RouteRuleRow,
  ThreadRow,
} from "@shared/readView";

import type { ConversationView } from "./conversationView";
import {
  gatewayError,
  GatewayRequestError,
  isUnreachable,
  memberPresence,
  normalizePresence,
  parseQualifiedName,
  presenceLabel,
  remoteNodeOf,
  unreachableReason,
} from "./remoteMember";

// ── display row types (what the presentational views render) ──────────────────

export interface FeedRow {
  src: string;
  title: string;
  meta: string;
  routedTo: string[];
}

export interface AdminRow {
  name: string;
  presence: PresenceValue;
  harness: string;
  tier: string;
  status: string;
  /** Home node of a remote agent: lifecycle actions belong to that node, not here. */
  node?: string;
}

export interface MemberItem {
  glyph: string;
  /** Render-safe presence, including `unreachable` for a remote member whose link is down. */
  presence: PresenceValue;
  name: string;
  state: string;
  /** Stable identity (DM route key). Absent for rows the directory no longer knows. */
  agentId?: string;
  /** Registration kind (`agent`, `trusted.agent`, `human`, ...). */
  kind?: string;
  /** Home node when the member is projected from a linked peer Gateway. */
  node?: string;
}

/** A member that can be added to a thread. */
export interface MemberCandidate {
  name: string;
  node?: string;
  unreachable?: boolean;
}

export type Fact = { dt: string; dd: string };

// ── helpers ───────────────────────────────────────────────────────────────────

async function getJson<T>(path: string): Promise<T> {
  const res = await gatewayFetch(path, { headers: { accept: "application/json" } });
  if (!res.ok) throw new Error(`read-view ${path} → HTTP ${res.status}`);
  return (await res.json()) as T;
}

/**
 * Render-safe presence, matching the Gateway's own present/offline split (see
 * `normalizePresence`). `unreachable` (a remote member whose link is down) stays its own state.
 */
const presenceOf = (v: string | undefined): PresenceValue => normalizePresence(v);

const glyphOf = (name: string): string =>
  (name.trim()[0] ?? "?").toUpperCase();

/** A compact relative-time label from an epoch-ms stamp. */
function timeAgo(when: number | undefined): string {
  if (!when) return "";
  const secs = Math.max(0, Math.round((Date.now() - when) / 1000));
  if (secs < 60) return `${secs}s ago`;
  const mins = Math.round(secs / 60);
  if (mins < 60) return `${mins}m ago`;
  const hrs = Math.round(mins / 60);
  if (hrs < 24) return `${hrs}h ago`;
  return `${Math.round(hrs / 24)}d ago`;
}

const presenceState = (m: MemberRow): string => {
  if (isUnreachable(m.presence)) {
    const node = remoteNodeOf(m);
    return node ? `unreachable · link to ${node} is down` : "unreachable";
  }
  return m.currentWork ? `${presenceOf(m.presence)} · ${m.currentWork}` : presenceOf(m.presence);
};

/** Local members first (directory order), then remote members grouped by node, then name. */
function localFirst<T extends { node?: string; name: string }>(rows: T[]): T[] {
  const local = rows.filter((r) => !r.node);
  const remote = rows
    .filter((r) => r.node)
    .sort((a, b) => a.node!.localeCompare(b.node!) || a.name.localeCompare(b.name));
  return [...local, ...remote];
}

function toMemberItem(m: MemberRow): MemberItem {
  const node = remoteNodeOf(m);
  return {
    glyph: glyphOf(m.name),
    presence: presenceOf(m.presence),
    name: m.name,
    state: presenceState(m),
    ...(m.agentId ? { agentId: m.agentId } : {}),
    ...(m.kind ? { kind: m.kind } : {}),
    ...(node ? { node } : {}),
  };
}

// ── raw read-view queries ─────────────────────────────────────────────────────
//
// These read GLOBALLY (no `?project=`): a "project" is a console-only grouping of threads now
// (see `@app/projects`), not a daemon scope. Sending the active group's id as `?project=` to the
// daemon read-view would match no backend project and return nothing — which is what made the
// Admin table / rosters go empty whenever a project was selected.

// Read views refresh over HTTP, without a shared shell WebSocket.
// Periodic reads pause in hidden tabs; stale data refreshes on return.
const FALLBACK_REFETCH_MS = 30_000;
const visibleFallbackInterval = (): number | false =>
  typeof document !== "undefined" && document.hidden ? false : FALLBACK_REFETCH_MS;

/** The member directory (agents + humans/apps, incl. offline). Polled so the roster stays live. */
export function useMembers() {
  return useQuery({
    queryKey: qk.members("all"),
    queryFn: () =>
      getJson<MemberRow[]>("/api/v1/members?includeOffline=true"),
    refetchInterval: visibleFallbackInterval,
    refetchOnWindowFocus: true,
  });
}

/** Named threads (channels) with their member names. Polled so channels stay live. */
export function useThreads() {
  return useQuery({
    queryKey: qk.threads(),
    queryFn: () => getJson<ThreadRow[]>("/api/v1/threads"),
    refetchInterval: visibleFallbackInterval,
    refetchOnWindowFocus: true,
  });
}

/**
 * The member rows of one thread, derived from the read-view: the thread's member
 * names (`/threads`) cross-referenced against the directory (`/members`) for
 * presence/role/work. Pure read-view, so it degrades to `[]`.
 */
function useThreadMemberRows(thread: string | undefined): MemberRow[] {
  const threads = useThreads();
  const members = useMembers();
  if (!thread) return [];
  const threadMembers = (threads.data ?? []).find((t) => t.name === thread)?.members ?? [];
  const names = new Set(threadMembers);
  const known = (members.data ?? []).filter((m) => names.has(m.name));
  // A remote member stays in the thread after its link (and so its projection) is removed.
  // Keep it visible so it can still be removed; local rows are unchanged.
  const knownNames = new Set(known.map((m) => m.name));
  const orphanedRemote = threadMembers
    .filter((name) => !knownNames.has(name))
    .flatMap((name): MemberRow[] => {
      const qualified = parseQualifiedName(name);
      return qualified
        ? [{
            name,
            sessionId: "",
            presence: "offline",
            currentWork: `no link to ${qualified.node}`,
            remote: true,
            node: qualified.node,
            remoteName: qualified.name,
          }]
        : [];
    });
  return [...known, ...orphanedRemote];
}

/** The Pub feed: incoming external notifications (who-got-what audit). */
export function useNotifications() {
  return useQuery({
    queryKey: qk.notifications(),
    queryFn: () => getJson<NotificationRow[]>("/api/v1/notifications"),
    refetchInterval: visibleFallbackInterval,
    refetchOnWindowFocus: true,
  });
}

/** Standing routing rules. */
export function useRoutingRules() {
  return useQuery({
    queryKey: qk.routingRules(),
    queryFn: () => getJson<RouteRuleRow[]>("/api/v1/routing-rules"),
    refetchInterval: visibleFallbackInterval,
    refetchOnWindowFocus: true,
  });
}

/** A peer link as `GET /api/v1/links` returns it (only the fields the console reads). */
interface PeerLinkRow {
  node: string;
  status?: string;
}

/** Which threads are shared on which peer link, from `GET /api/v1/links/:node/threads`. */
export interface SharedThreadLink {
  node: string;
  /** The link is not connected: posts to this thread are refused until it reconnects. */
  unreachable: boolean;
  threads: string[];
}

/**
 * Every peer link with the threads shared on it. A Gateway without peer links (or one that
 * refuses the read) yields `[]`, so channels simply show no shared indicator.
 */
export function useSharedThreadLinks() {
  return useQuery({
    queryKey: qk.sharedThreads(),
    queryFn: async (): Promise<SharedThreadLink[]> => {
      const res = await gatewayFetch("/api/v1/links", { headers: { accept: "application/json" } });
      if (!res.ok) return [];
      const body = (await res.json()) as { links?: PeerLinkRow[] };
      const links = body.links ?? [];
      return Promise.all(
        links.map(async (link): Promise<SharedThreadLink> => {
          const threads = await gatewayFetch(
            `/api/v1/links/${encodeURIComponent(link.node)}/threads`,
            { headers: { accept: "application/json" } },
          )
            .then(async (r): Promise<string[]> => {
              if (!r.ok) return [];
              const shared = (await r.json()) as { threads?: Array<{ threadName: string }> };
              return (shared.threads ?? []).map((t) => t.threadName);
            })
            .catch((): string[] => []);
          return { node: link.node, unreachable: link.status !== "connected", threads };
        }),
      );
    },
    refetchInterval: visibleFallbackInterval,
    refetchOnWindowFocus: true,
  });
}

// ── mapped, ready-to-render selectors ─────────────────────────────────────────

/** Pub feed rows mapped from live notifications. */
export function usePubFeed(): { rows: FeedRow[]; isLoading: boolean } {
  const q = useNotifications();
  const rows = (q.data ?? []).map<FeedRow>((n) => ({
    src: n.source ?? "—",
    title: n.topic ? `topic: ${n.topic}` : n.notifId,
    meta: [n.routedTo.length ? `→ ${n.routedTo.join(", ")}` : "unrouted", timeAgo(n.when)]
      .filter(Boolean)
      .join(" · "),
    routedTo: n.routedTo,
  }));
  return { rows, isLoading: q.isLoading };
}

/** The Admin agents table: members that are agents. */
export function useAdminAgents(): { rows: AdminRow[]; isLoading: boolean } {
  const q = useMembers();
  const rows = (q.data ?? [])
    .filter(isAgentMember)
    .map<AdminRow>((m) => {
      const node = remoteNodeOf(m);
      return {
        name: m.name,
        presence: presenceOf(m.presence),
        harness: m.agent ?? "—",
        tier: m.tier ?? "agent",
        status: presenceState(m),
        ...(node ? { node } : {}),
      };
    });
  return { rows, isLoading: q.isLoading };
}

/** Roster for the context panel: a thread's members, or the whole directory. */
export function useRoster(thread?: string): { members: MemberItem[]; isLoading: boolean } {
  const all = useMembers();
  const threadRows = useThreadMemberRows(thread);
  const rows = thread ? threadRows : all.data ?? [];
  const members = localFirst(rows.map(toMemberItem));
  return { members, isLoading: all.isLoading };
}

/**
 * Members of `thread` offered for `@` mentions in its composer: local names and remote
 * `name@node` with their node. No thread (a DM) → `[]`.
 */
export function useMentionCandidates(thread?: string): Array<{ name: string; node?: string }> {
  return useThreadMemberRows(thread)
    .filter((m) => typeof m.name === "string" && m.name.length > 0)
    .map((m) => {
      const node = remoteNodeOf(m);
      return { name: m.name, ...(node ? { node } : {}) };
    });
}

/**
 * Members that can be added to `thread`: the directory minus who is already in it, local
 * first, remote (`name@node`) after with their node and reachability.
 */
export function useThreadCandidates(thread: string): MemberCandidate[] {
  const directory = useMembers();
  const present = new Set(useThreadMemberRows(thread).map((m) => m.name));
  return localFirst(
    (directory.data ?? [])
      .filter((m) => !present.has(m.name))
      .map<MemberCandidate>((m) => {
        const node = remoteNodeOf(m);
        return {
          name: m.name,
          ...(node ? { node } : {}),
          ...(node && isUnreachable(m.presence) ? { unreachable: true } : {}),
        };
      }),
  );
}

/** Resolve canonical agent ids first while retaining legacy display-name deep links. */
function memberForAgentReference(
  rows: MemberRow[] | undefined,
  agentReference: string,
): MemberRow | undefined {
  return rows?.find((row) => row.agentId === agentReference)
    ?? rows?.find((row) => row.name === agentReference);
}

/** Agent-detail facts for the DM context panel. `undefined` until resolved. */
export function useAgentFacts(agentReference: string): { facts: Fact[]; isLoading: boolean; found: boolean } {
  const q = useMembers();
  const m = memberForAgentReference(q.data, agentReference);
  const node = m ? remoteNodeOf(m) : undefined;
  const facts: Fact[] = m
    ? [
        { dt: "Name", dd: m.name },
        ...(node ? [{ dt: "Node", dd: `${node} (remote)` }] : []),
        { dt: "Harness", dd: m.agent ?? "—" },
        { dt: "Status", dd: presenceState(m) },
      ]
    : [];
  return { facts, isLoading: q.isLoading, found: !!m };
}

/** Routing-rule facts for the Pub context panel. */
export function usePubRuleFacts(): { facts: Fact[]; isLoading: boolean } {
  const q = useRoutingRules();
  const facts = (q.data ?? []).map<Fact>((r) => ({
    dt: `${r.source ?? r.topic ?? "any"} →`,
    dd: r.to,
  }));
  return { facts, isLoading: q.isLoading };
}

/** Tier summary for the Admin context panel — counts derived from the roster. */
export function useTierFacts(): { facts: Fact[]; isLoading: boolean } {
  const q = useMembers();
  const all = q.data ?? [];
  const agents = all.filter(isAgentMember);
  const online = all.filter((m) => presenceOf(m.presence) === "online");
  const facts: Fact[] = [
    { dt: "Members", dd: String(all.length) },
    { dt: "Agents", dd: String(agents.length) },
    { dt: "Online", dd: String(online.length) },
  ];
  return { facts, isLoading: q.isLoading };
}

// ── mutations ─────────────────────────────────────────────────────────────────

/**
 * Spawn a new headless agent. POSTs to `/api/v1/agents` with `{kind, name?}`
 * Fleet push refreshes the canonical roster; the visible-tab fallback covers a
 * missed event without a mutation-triggered refetch storm.
 */
export function useSpawnAgent() {
  return useMutation({
    mutationFn: async ({ kind, name }: { kind: string; name?: string }) => {
      const res = await gatewayFetch("/api/v1/agents", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ kind, ...(name ? { name } : {}) }),
      });
      if (!res.ok) throw new Error(`spawn-agent → HTTP ${res.status}`);
      return res.json();
    },
  });
}

/** The three distinct agent lifecycle ops. */
export type AgentOp = "kill" | "evict" | "delete";

/**
 * Run a lifecycle op on an agent via `DELETE /api/v1/agents/:id?<op>=1`, where `:id` may be a
 * stable agent id or current name:
 *   - `kill`   → terminate the harness process (record kept; resumable by DMing again)
 *   - `evict`  → remove the agent from every thread (session + process kept)
 *   - `delete` → purge the agent entirely (daemon store + the web console's Turso conversation)
 * Deterministic delete state is patched directly; other lifecycle state arrives
 * over the daemon fleet event lane.
 */
export function useAgentOp() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: async ({ name, op }: { name: string; op: AgentOp }) => {
      const url = `/api/v1/agents/${encodeURIComponent(name)}?${op}=1`;
      const res = await gatewayFetch(url, { method: "DELETE" });
      if (!res.ok) throw new Error(`${op}-agent → HTTP ${res.status}`);
      return res.status === 204 ? null : res.json();
    },
    onSuccess: (_data, { name, op }) => {
      if (op === "delete") {
        queryClient.setQueryData<MemberRow[]>(qk.members("all"), (rows) =>
          rows?.filter((row) => row.name !== name),
        );
      }
    },
  });
}

/**
 * Grant or revoke an agent's durable admin tier. The daemon enforces the
 * human-admin-only gate; the UI exposes the same command as the CLI escape hatch.
 */
export function useGrantTier() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: async ({ name, tier }: { name: string; tier: "agent" | "admin" }) => {
      const res = await gatewayFetch(`/api/v1/agents/${encodeURIComponent(name)}/tier`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ tier }),
      });
      if (!res.ok) throw new Error(`grant-tier → HTTP ${res.status}`);
      return res.json();
    },
    onSuccess: (_data, { name, tier }) => {
      queryClient.setQueryData<MemberRow[]>(qk.members("all"), (rows) =>
        rows?.map((row) => row.name === name ? { ...row, tier } : row),
      );
    },
  });
}

/**
 * Add an agent/member to an existing thread. POSTs to `/api/v1/threads/:name/members` with
 * `{member}` and patches the canonical thread row directly.
 */
export function useAddThreadMember() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: async ({ thread, member }: { thread: string; member: string }) => {
      const res = await gatewayFetch(
        `/api/v1/threads/${encodeURIComponent(thread)}/members`,
        {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ member }),
        },
      );
      if (!res.ok) {
        throw await gatewayError(res, `add-thread-member → HTTP ${res.status}`);
      }
      return res.status === 204 ? null : res.json();
    },
    // A refused add may still have changed membership server-side: re-read the truth.
    onError: () => {
      void queryClient.invalidateQueries({ queryKey: qk.threads() });
      void queryClient.invalidateQueries({ queryKey: qk.members("all") });
    },
    onSuccess: (_data, { thread, member }) => {
      queryClient.setQueryData<ThreadRow[]>(qk.threads(), (rows) =>
        rows?.map((row) => row.name === thread && !row.members.includes(member)
          ? { ...row, members: [...row.members, member] }
          : row),
      );
    },
  });
}

/** Remove a member from a thread. `DELETE /api/v1/threads/:name/members/:member`. */
export function useRemoveThreadMember() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: async ({ thread, member }: { thread: string; member: string }) => {
      const res = await gatewayFetch(
        `/api/v1/threads/${encodeURIComponent(thread)}/members/${encodeURIComponent(member)}`,
        { method: "DELETE" },
      );
      if (!res.ok) {
        throw await gatewayError(res, `remove-thread-member → HTTP ${res.status}`);
      }
      return res.status === 204 ? null : res.json();
    },
    onError: () => {
      void queryClient.invalidateQueries({ queryKey: qk.threads() });
      void queryClient.invalidateQueries({ queryKey: qk.members("all") });
    },
    onSuccess: (_data, { thread, member }) => {
      queryClient.setQueryData<ThreadRow[]>(qk.threads(), (rows) =>
        rows?.map((row) => row.name === thread
          ? { ...row, members: row.members.filter((name) => name !== member) }
          : row),
      );
    },
  });
}

/**
 * Rename a thread while preserving membership and message history. `PATCH /api/v1/threads/:name`
 * accepts the new visible name; the daemon enforces admin-tier permission.
 */
export function useRenameThread() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: async ({ thread, name }: { thread: string; name: string }) => {
      const res = await gatewayFetch(
        `/api/v1/threads/${encodeURIComponent(thread)}`,
        {
          method: "PATCH",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ name }),
        },
      );
      if (!res.ok) {
        let detail = `rename-thread HTTP ${res.status}`;
        try {
          const body = (await res.json()) as { error?: string; message?: string };
          detail = body.error ?? body.message ?? detail;
        } catch {
          // Non-JSON errors still surface the status above.
        }
        throw new Error(detail);
      }
      return res.json() as Promise<{ name: string; previous: string }>;
    },
    onMutate: async ({ thread, name }) => {
      await queryClient.cancelQueries({ queryKey: qk.threads() });
      const previous = queryClient.getQueryData<ThreadRow[]>(qk.threads());
      queryClient.setQueryData<ThreadRow[]>(qk.threads(), (rows) =>
        rows?.map((row) => (row.name === thread ? { ...row, name } : row)),
      );
      return { previous };
    },
    onError: (_error, _vars, ctx) => {
      if (ctx?.previous) queryClient.setQueryData(qk.threads(), ctx.previous);
    },
  });
}

/** Archive a thread while preserving its durable history. `POST /api/v1/threads/:name/archive`. */
export function useArchiveThread() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: async ({ thread }: { thread: string }) => {
      const res = await gatewayFetch(
        `/api/v1/threads/${encodeURIComponent(thread)}/archive`,
        { method: "POST" },
      );
      if (!res.ok) throw new Error(`archive-thread → HTTP ${res.status}`);
      return res.status === 204 ? null : res.json();
    },
    onSuccess: (_data, { thread }) => {
      queryClient.setQueryData<ThreadRow[]>(qk.threads(), (rows) =>
        rows?.filter((row) => row.name !== thread),
      );
    },
  });
}

/** Delete a thread from active routing while retaining durable message rows. `DELETE /api/v1/threads/:name`. */
export function useDeleteThread() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: async ({ thread }: { thread: string }) => {
      const res = await gatewayFetch(
        `/api/v1/threads/${encodeURIComponent(thread)}`,
        { method: "DELETE" },
      );
      if (!res.ok) throw new Error(`delete-thread → HTTP ${res.status}`);
      return res.status === 204 ? null : res.json();
    },
    onSuccess: (_data, { thread }) => {
      queryClient.setQueryData<ThreadRow[]>(qk.threads(), (rows) =>
        rows?.filter((row) => row.name !== thread),
      );
    },
  });
}

// ── notification sources ──────────────────────────────────────────────────────

/** The registered notification sources. Polled so changes made via CLI are reflected quickly. */
export function useSources(): { sources: Source[]; isLoading: boolean } {
  const q = useQuery({
    queryKey: qk.sources(),
    queryFn: () =>
      getJson<SourceListResponse>("/api/v1/sources").then((r) => r.sources),
    refetchInterval: visibleFallbackInterval,
    refetchOnWindowFocus: true,
  });
  return { sources: q.data ?? [], isLoading: q.isLoading };
}

/** Register a new notification source. Returns the new `Source` + plaintext token (shown once). */
export function useRegisterSource() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: async ({
      name,
      topic,
    }: {
      name: string;
      topic?: string;
    }): Promise<SourceRegisterResponse> => {
      const res = await gatewayFetch("/api/v1/sources", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ name, ...(topic ? { topic } : {}) }),
      });
      if (!res.ok) throw new Error(`register-source → HTTP ${res.status}`);
      return res.json() as Promise<SourceRegisterResponse>;
    },
    onSuccess: ({ source }) => {
      queryClient.setQueryData<Source[]>(qk.sources(), (rows) => [
        ...(rows ?? []).filter((row) => row.name !== source.name),
        source,
      ]);
    },
  });
}

/** Enable a source (POST /api/v1/sources/:name/enable). */
export function useEnableSource() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: async ({ name }: { name: string }) => {
      const res = await gatewayFetch(
        `/api/v1/sources/${encodeURIComponent(name)}/enable`,
        { method: "POST" },
      );
      if (!res.ok) throw new Error(`enable-source → HTTP ${res.status}`);
      return res.status === 204 ? null : res.json();
    },
    onSuccess: (_data, { name }) => {
      queryClient.setQueryData<Source[]>(qk.sources(), (rows) =>
        rows?.map((row) => row.name === name ? { ...row, enabled: true } : row),
      );
    },
  });
}

/** Disable a source (POST /api/v1/sources/:name/disable). */
export function useDisableSource() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: async ({ name }: { name: string }) => {
      const res = await gatewayFetch(
        `/api/v1/sources/${encodeURIComponent(name)}/disable`,
        { method: "POST" },
      );
      if (!res.ok) throw new Error(`disable-source → HTTP ${res.status}`);
      return res.status === 204 ? null : res.json();
    },
    onSuccess: (_data, { name }) => {
      queryClient.setQueryData<Source[]>(qk.sources(), (rows) =>
        rows?.map((row) => row.name === name ? { ...row, enabled: false } : row),
      );
    },
  });
}

/** Rotate a source's token (POST /api/v1/sources/:name/rotate). Returns the new plaintext token. */
export function useRotateSource() {
  return useMutation({
    mutationFn: async ({
      name,
    }: {
      name: string;
    }): Promise<SourceTokenResponse> => {
      const res = await gatewayFetch(
        `/api/v1/sources/${encodeURIComponent(name)}/rotate`,
        { method: "POST" },
      );
      if (!res.ok) throw new Error(`rotate-source → HTTP ${res.status}`);
      return res.json() as Promise<SourceTokenResponse>;
    },
  });
}

/** Remove a source (DELETE /api/v1/sources/:name). */
export function useRemoveSource() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: async ({ name }: { name: string }) => {
      const res = await gatewayFetch(
        `/api/v1/sources/${encodeURIComponent(name)}`,
        { method: "DELETE" },
      );
      if (!res.ok) throw new Error(`remove-source → HTTP ${res.status}`);
      return res.status === 204 ? null : res.json();
    },
    onSuccess: (_data, { name }) => {
      queryClient.setQueryData<Source[]>(qk.sources(), (rows) =>
        rows?.filter((row) => row.name !== name),
      );
    },
  });
}

// ── conversation header builders (live pane chrome) ───────────────────────────

/** Build a channel/team pane header from the live thread roster. */
export function useChannelView(name: string): ConversationView {
  const rows = useThreadMemberRows(name);
  const faces: Face[] | undefined = rows.length
    ? rows.slice(0, 6).map<Face>((m) => ({
        glyph: glyphOf(m.name),
        presence: presenceOf(m.presence),
      }))
    : undefined;
  const topic = rows.length ? `${rows.length} member${rows.length === 1 ? "" : "s"}` : undefined;
  const shared = (useSharedThreadLinks().data ?? [])
    .filter((link) => link.threads.includes(name))
    .map((link) => ({ node: link.node, unreachable: link.unreachable }));
  return {
    key: name,
    ...(shared.length ? { sharedWith: shared } : {}),
    title: name,
    target: { verb: "post", thread: name },
    glyph: "#",
    topic,
    faces,
    composerPlaceholder: `Message #${name}`,
    composerLabel: `Message #${name}`,
  };
}

/** Build a DM pane header from an exact agent id or legacy display name. */
export function useDmView(agentReference: string): ConversationView {
  const { data } = useMembers();
  const m = memberForAgentReference(data, agentReference);
  const displayName = m?.name ?? agentReference;
  const node = m ? remoteNodeOf(m) : undefined;
  const unreachable = !!node && isUnreachable(m?.presence);
  return {
    key: m?.agentId ?? agentReference,
    title: displayName,
    target: {
      verb: "dm",
      name: displayName,
      ...(m?.agentId ? { agentId: m.agentId } : {}),
    },
    presence: m ? memberPresence(m.presence) : presenceOf(undefined),
    ...(m
      ? {
          subtitle: [presenceLabel(memberPresence(m.presence)), m.currentWork?.trim()]
            .filter(Boolean)
            .join(" · "),
        }
      : {}),
    ...(node
      ? {
          remoteNode: node,
          topic: unreachable ? `remote · ${node} · unreachable` : `remote · ${node}`,
        }
      : {}),
    ...(unreachable ? { composerDisabledReason: unreachableReason(displayName, node) } : {}),
    composerPlaceholder: `Message ${displayName}`,
    composerLabel: `Message ${displayName}`,
  };
}

// ── needs you: pending permission requests (owner sessions only) ─────────────

/** One pending `session/request_permission` an agent is waiting on. */
export interface PendingPermission {
  agentId: string;
  name: string;
  sessionId: string;
  runtimeId: string;
  requestId: string;
  /** What the agent asks to do (the tool call title). */
  title: string;
  /** The one-time allow option, or the request's only allow option (then `allowAlways`). */
  allowOptionId?: string;
  /** The only allow option the request offers is permanent: the button must say so. */
  allowAlways?: boolean;
  /** The one-time reject option, or the request's only reject option (then `denyAlways`). */
  denyOptionId?: string;
  /** The only reject option the request offers is permanent: the button must say "Always deny". */
  denyAlways?: boolean;
}

/**
 * Pick the answer a plain Allow / Deny sends: always the one-time option (`allow_once`,
 * `reject_once`) when the request offers it. A permanent option is used only when it is the
 * request's sole allow (or reject) option, and is then flagged so its button reads "Always allow"
 * (or "Always deny"). A plain Deny with no one-time reject cancels the request instead.
 */
export function permissionChoices(options: Array<{ optionId?: string; kind?: string }>): {
  allowOptionId?: string;
  allowAlways?: boolean;
  denyOptionId?: string;
  denyAlways?: boolean;
} {
  const pick = (kinds: string[]) => {
    for (const kind of kinds) {
      const found = options.find((o) => o.kind === kind && o.optionId);
      if (found) return found;
    }
    return undefined;
  };
  const allow = pick(["allow_once", "allow_always"]);
  const deny = pick(["reject_once", "reject_always"]);
  return {
    ...(allow?.optionId ? { allowOptionId: allow.optionId } : {}),
    ...(allow?.kind === "allow_always" ? { allowAlways: true } : {}),
    ...(deny?.optionId ? { denyOptionId: deny.optionId } : {}),
    ...(deny?.kind === "reject_always" ? { denyAlways: true } : {}),
  };
}

interface AcpRequestOption {
  optionId?: string;
  kind?: string;
}

interface AcpRequestItem {
  requestId?: string;
  runtimeId?: string;
  method?: string;
  params?: {
    toolCall?: { title?: string; kind?: string };
    options?: AcpRequestOption[];
  };
}

const NEEDS_YOU_REFETCH_MS = 15_000;

/**
 * Pending permission/approval requests across the local agents, read from the existing
 * per-session `GET /api/v1/sessions/:id/acp-requests` (one call per present agent; the members
 * row carries no pending count yet). Only an owner (passkey or local operator) may read them:
 * the Gateway refuses scoped device keys, so pass `enabled = false` for those and nothing is sent.
 * Agent questions (`elicitation/create`) are answered in the DM, so they are not listed here.
 */
export function useNeedsYou(enabled: boolean): PendingPermission[] {
  const members = useMembers();
  const agents = (members.data ?? []).filter(
    (m) =>
      isAgentMember(m) &&
      !m.remote &&
      typeof m.agentId === "string" &&
      m.agentId.length > 0 &&
      typeof m.sessionId === "string" &&
      m.sessionId.length > 0 &&
      normalizePresence(m.presence) !== "offline",
  );
  const results = useQueries({
    queries: agents.map((m) => ({
      queryKey: [...qk.members("all"), "acp-requests", m.sessionId],
      enabled,
      refetchInterval: () => (enabled ? visibleFallbackIntervalFor(NEEDS_YOU_REFETCH_MS) : false),
      retry: false,
      queryFn: async (): Promise<PendingPermission[]> => {
        const res = await gatewayFetch(
          `/api/v1/sessions/${encodeURIComponent(m.sessionId)}/acp-requests?agentId=${encodeURIComponent(m.agentId!)}`,
          { headers: { accept: "application/json" } },
        );
        if (!res.ok) return [];
        const body = (await res.json()) as { runtimeId?: string; items?: AcpRequestItem[] };
        return (body.items ?? [])
          .filter((item) => item.method === "session/request_permission" && item.requestId)
          .map((item) => {
            const choices = permissionChoices(item.params?.options ?? []);
            return {
              agentId: m.agentId!,
              name: m.name,
              sessionId: m.sessionId,
              runtimeId: item.runtimeId ?? body.runtimeId ?? m.sessionId,
              requestId: item.requestId!,
              title: item.params?.toolCall?.title?.trim() || "Permission request",
              ...choices,
            };
          });
      },
    })),
  });
  return enabled ? results.flatMap((r) => r.data ?? []) : [];
}

function visibleFallbackIntervalFor(ms: number): number | false {
  return typeof document !== "undefined" && document.hidden ? false : ms;
}

/** Allow or deny a pending permission request (`POST …/acp-requests/:id/respond`). */
export function useRespondPermission() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: async ({ request, allow }: { request: PendingPermission; allow: boolean }) => {
      const optionId = allow ? request.allowOptionId : request.denyOptionId;
      // Allow only ever sends an allow option the request offered. Deny without a reject option
      // cancels the request, which the agent treats as not allowed.
      if (allow && !optionId) throw new Error("This request has no allow option.");
      const outcome = optionId ? { outcome: "selected", optionId } : { outcome: "cancelled" };
      const res = await gatewayFetch(
        `/api/v1/sessions/${encodeURIComponent(request.sessionId)}/acp-requests/${encodeURIComponent(request.requestId)}/respond?agentId=${encodeURIComponent(request.agentId)}`,
        {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ runtimeId: request.runtimeId, method: "session/request_permission", outcome }),
        },
      );
      if (!res.ok) throw await gatewayError(res, `respond → HTTP ${res.status}`);
      return res.json().catch(() => ({}));
    },
    onSuccess: (_data, { request }) => {
      void queryClient.invalidateQueries({
        queryKey: [...qk.members("all"), "acp-requests", request.sessionId],
      });
    },
    onError: (_err, { request }) => {
      // Re-bind to the live request/runtime snapshot after WS reconnect or stale card 404/409.
      void queryClient.invalidateQueries({
        queryKey: [...qk.members("all"), "acp-requests", request.sessionId],
      });
    },
  });
}

/**
 * Build an agent-session pane header from the live member row (presence). Used
 * by the `/agent/$handle` route — mirrors `useDmView` but does NOT set a `dm`
 * target (the route drives the session via `useAgentSession` directly, not via
 * `LiveConversationPane`'s target-based wiring).
 */
export function useAgentSessionView(name: string, sessionId?: string): {
  title: string;
  agentId?: string;
  presence: ReturnType<typeof presenceOf>;
  /** Home node of a remote agent; the session observe/prompt carry it as explicit `node`. */
  remoteNode?: string;
  topic?: string;
  /** The link to the remote agent's node is down: the session cannot be prompted. */
  composerDisabledReason?: string;
  composerPlaceholder: string;
  composerLabel: string;
} {
  const { data } = useMembers();
  const m = data?.find((x) => x.name === name && (!sessionId || x.sessionId === sessionId));
  // A `name@node` handle names a remote agent even before the roster has loaded.
  const node = (m ? remoteNodeOf(m) : undefined) ?? parseQualifiedName(name)?.node;
  const unreachable = !!node && isUnreachable(m?.presence);
  return {
    title: name,
    agentId: sessionId ? m?.agentId : undefined,
    presence: presenceOf(m?.presence),
    ...(node
      ? {
          remoteNode: node,
          topic: unreachable ? `remote · ${node} · unreachable` : `remote · ${node}`,
        }
      : {}),
    ...(unreachable ? { composerDisabledReason: unreachableReason(name, node) } : {}),
    composerPlaceholder: `Message ${name}`,
    composerLabel: `Message ${name}`,
  };
}

// ── owner devices & remote access (T-956 / T-957) ─────────────────────────────

export function useDevicesOverview(enabled = true) {
  return useQuery({
    queryKey: qk.devices(),
    enabled,
    queryFn: async (): Promise<DevicesOverviewDto> => {
      const res = await gatewayFetch("/api/v1/devices", {
        headers: { accept: "application/json" },
      });
      if (!res.ok) throw await gatewayError(res, `devices → HTTP ${res.status}`);
      return (await res.json()) as DevicesOverviewDto;
    },
    refetchInterval: visibleFallbackInterval,
    refetchOnWindowFocus: true,
    retry: (count, error) => {
      if (error instanceof GatewayRequestError && (error.status === 401 || error.status === 403)) {
        return false;
      }
      return count < 1;
    },
  });
}

export function useRemoteAccess(enabled = true) {
  return useQuery({
    queryKey: qk.remoteAccess(),
    enabled,
    queryFn: async (): Promise<RemoteAccessPolicyDto> => {
      const res = await gatewayFetch("/api/v1/admin/settings/remote-access", {
        headers: { accept: "application/json" },
      });
      if (!res.ok) throw await gatewayError(res, `remote-access → HTTP ${res.status}`);
      return (await res.json()) as RemoteAccessPolicyDto;
    },
    retry: (count, error) => {
      if (error instanceof GatewayRequestError && (error.status === 401 || error.status === 403)) {
        return false;
      }
      return count < 1;
    },
  });
}

export function useIssueEnrollment() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: async (opts: { ttlMs?: number } = {}): Promise<IssuedEnrollmentDto> => {
      const res = await gatewayFetch("/api/v1/devices/enrollments", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(opts.ttlMs !== undefined ? { ttlMs: opts.ttlMs } : {}),
      });
      if (!res.ok) throw await gatewayError(res, `issue-enrollment → HTTP ${res.status}`);
      return (await res.json()) as IssuedEnrollmentDto;
    },
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: qk.devices() });
    },
  });
}

export function useApproveEnrollment() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: async ({
      enrollmentId,
      confirmationCode,
      role,
      ownerName,
      scopes,
      resources,
      operateTtlMs,
    }: {
      enrollmentId: string;
      confirmationCode: string;
      role?: "device" | "owner";
      ownerName?: string;
      scopes?: string[];
      resources?: {
        agentIds?: string[];
        threadIds?: string[];
        projectIds?: string[];
        operateActions?: string[];
        denyAgentIds?: string[];
        denyThreadIds?: string[];
      };
      operateTtlMs?: number;
    }) => {
      const res = await gatewayFetch(
        `/api/v1/devices/enrollments/${encodeURIComponent(enrollmentId)}/approve`,
        {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({
            confirmationCode,
            ...(role ? { role } : {}),
            ...(ownerName ? { ownerName } : {}),
            ...(scopes !== undefined ? { scopes } : {}),
            ...(resources !== undefined ? { resources } : {}),
            ...(operateTtlMs !== undefined ? { operateTtlMs } : {}),
          }),
        },
      );
      if (!res.ok) throw await gatewayError(res, `approve-enrollment → HTTP ${res.status}`);
      return res.json();
    },
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: qk.devices() });
    },
  });
}

export function useRefuseEnrollment() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: async ({ enrollmentId, reason }: { enrollmentId: string; reason?: string }) => {
      const res = await gatewayFetch(
        `/api/v1/devices/enrollments/${encodeURIComponent(enrollmentId)}/refuse`,
        {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify(reason ? { reason } : {}),
        },
      );
      if (!res.ok) throw await gatewayError(res, `refuse-enrollment → HTTP ${res.status}`);
      return res.json();
    },
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: qk.devices() });
    },
  });
}

export function useUpdateDeviceGrants() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: async ({
      deviceId,
      scopes,
      resources,
      operateTtlMs,
    }: {
      deviceId: string;
      scopes: DeviceScope[];
      resources?: RemoteDeviceResourcesDto;
      operateTtlMs?: number;
    }) => {
      const res = await gatewayFetch(`/api/v1/devices/${encodeURIComponent(deviceId)}/grants`, {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          scopes,
          ...(resources !== undefined ? { resources } : {}),
          ...(operateTtlMs !== undefined ? { operateTtlMs } : {}),
        }),
      });
      if (!res.ok) throw await gatewayError(res, `update-grants → HTTP ${res.status}`);
      return res.json();
    },
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: qk.devices() });
    },
  });
}

export function useRevokeDevice() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: async ({
      deviceId,
      reason,
      scope,
    }: {
      deviceId: string;
      reason?: string;
      scope?: "everywhere" | "local";
    }) => {
      const res = await gatewayFetch(`/api/v1/devices/${encodeURIComponent(deviceId)}/revoke`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          ...(reason ? { reason } : {}),
          ...(scope ? { scope } : {}),
        }),
      });
      if (!res.ok) throw await gatewayError(res, `revoke-device → HTTP ${res.status}`);
      return res.json();
    },
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: qk.devices() });
    },
  });
}

export function useUpdateRemoteAccess() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: async (input: {
      enabled: boolean;
      carrierMode?: "none" | "direct" | "proxy" | "relay";
      publicUrl?: string | null;
      relayUrl?: string | null;
      relayConsentAccepted?: boolean;
    }): Promise<RemoteAccessPolicyDto> => {
      const res = await gatewayFetch("/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(input),
      });
      if (!res.ok) throw await gatewayError(res, `update-remote-access → HTTP ${res.status}`);
      return (await res.json()) as RemoteAccessPolicyDto;
    },
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: qk.devices() });
      void queryClient.invalidateQueries({ queryKey: qk.remoteAccess() });
    },
  });
}
