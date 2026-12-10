// Phone Agents tab: Needs you (pending permission requests, with Allow/Deny), then Working,
// Online (idle shown on its own), and a folded "offline or unreachable" group. Rows open the DM.
// Data: the shared members query (`useAgentRoster`) and the existing per-session acp-requests
// (`useNeedsYou`, owner sessions only). Unread counts and last-activity times are not drawn: no
// Gateway API returns them yet.
import { useState } from "react";
import { Link } from "@tanstack/react-router";
import { ChevronDown, Hand } from "lucide-react";

import { useCurrentIdentity } from "@app/identity";
import { useNeedsYou, useRespondPermission, type PendingPermission } from "@modules/pane/liveData";
import { NodeBadge, presenceLabel } from "@modules/pane/remoteMember";
import { Button, PresenceDot, cn } from "@shared/ui";

import type { DmNavItem } from "../nav";
import { useAgentRoster } from "../useShellNav";
import { PHONE_BUTTON, PHONE_DANGER_BUTTON, PhoneAvatar, PhoneScreenHeader, PhoneSectionLabel } from "./PhoneParts";

type Filter = "all" | "needs" | "busy" | "online" | "offline";

const glyphOf = (name: string) => (name.trim()[0] ?? "?").toUpperCase();

function groupOf(agent: DmNavItem): Exclude<Filter, "all" | "needs"> {
  if (agent.presence === "busy") return "busy";
  if (agent.presence === "offline" || agent.presence === "unreachable") return "offline";
  return "online";
}

/** Owner sessions (passkey or local operator) may read and answer permission requests. */
export function useCanApprove(): boolean {
  const identity = useCurrentIdentity().data;
  if (!identity) return false;
  return identity.role === "owner" || (!identity.devicePrincipal && identity.tier === "admin");
}

function AgentRow({ agent }: { agent: DmNavItem }) {
  const status = agent.currentWork ?? presenceLabel(agent.presence);
  return (
    <div role="listitem">
      <Link
        to="/dm/$agent"
        params={{ agent: agent.agentId }}
        className="flex min-h-[64px] items-center gap-3 px-4 py-2 outline-none active:bg-white/[0.04] focus-visible:bg-white/[0.04]"
      >
        <PhoneAvatar glyph={glyphOf(agent.name)} presence={agent.presence} />
        <span className="min-w-0 flex-1 border-b border-border-subtle pb-2 pt-1">
          <span className="flex min-w-0 items-center gap-1.5">
            <span className="min-w-0 truncate text-[16px] font-semibold text-text-normal">{agent.name}</span>
            {agent.node && <NodeBadge node={agent.node} fullName={agent.name} compact />}
          </span>
          <span className="block truncate text-[14px] text-text-muted">{status}</span>
        </span>
      </Link>
    </div>
  );
}

function NeedsYouRow({ request, agent }: { request: PendingPermission; agent?: DmNavItem }) {
  const respond = useRespondPermission();
  const [error, setError] = useState<string>();
  const answer = (allow: boolean) => {
    setError(undefined);
    respond.mutate({ request, allow }, { onError: (e) => setError(e instanceof Error ? e.message : String(e)) });
  };
  return (
    <li className="flex flex-col gap-2 border-b border-border-subtle px-4 py-3">
      <Link
        to="/dm/$agent"
        params={{ agent: request.agentId }}
        className="flex min-w-0 items-center gap-3 outline-none"
      >
        <PhoneAvatar glyph={glyphOf(request.name)} presence={agent?.presence} />
        <span className="min-w-0 flex-1">
          <span className="flex items-center gap-2">
            <span className="truncate text-[16px] font-semibold text-text-normal">{request.name}</span>
            <span className="inline-flex shrink-0 items-center gap-1 rounded-pill bg-white px-2 py-0.5 text-[12px] font-semibold text-black">
              <Hand aria-hidden="true" size={13} strokeWidth={2} />
              Allow?
            </span>
          </span>
          <span className="block truncate text-[14px] text-text-muted">{request.title}</span>
        </span>
      </Link>
      <div className="flex gap-2 pl-[52px]">
        <button type="button" className={cn(PHONE_DANGER_BUTTON, "flex-1")}
          disabled={respond.isPending}
          onClick={() => answer(false)}
        >
          {request.denyAlways ? "Always deny" : "Deny"}
        </button>
        {request.allowOptionId && (
          <Button
            variant="secondary"
            className={cn(PHONE_BUTTON, "flex-1")}
            disabled={respond.isPending}
            onClick={() => answer(true)}
          >
            {request.allowAlways ? "Always allow" : "Allow"}
          </Button>
        )}
      </div>
      {error && <p role="alert" className="pl-[52px] text-[12px] text-[color:var(--lens-alert)]">{error}</p>}
    </li>
  );
}

export function PhoneAgents() {
  const roster = useAgentRoster();
  const canApprove = useCanApprove();
  const needs = useNeedsYou(canApprove);
  const [filter, setFilter] = useState<Filter>("all");
  const [showOffline, setShowOffline] = useState(false);

  const agents = roster.data ?? [];
  const byId = new Map(agents.map((a) => [a.agentId, a]));
  const groups = {
    busy: agents.filter((a) => groupOf(a) === "busy"),
    online: agents.filter((a) => groupOf(a) === "online"),
    offline: agents.filter((a) => groupOf(a) === "offline"),
  };
  const chips: Array<{ id: Filter; label: React.ReactNode; count: number; name: string }> = [
    { id: "all", label: "All", count: agents.length, name: "All agents" },
    ...(canApprove && needs.length > 0
      ? [{ id: "needs" as const, label: <Hand aria-hidden="true" size={14} />, count: needs.length, name: "Needs you" }]
      : []),
    { id: "busy", label: <PresenceDot presence="busy" />, count: groups.busy.length, name: "Working" },
    { id: "online", label: <PresenceDot presence="online" />, count: groups.online.length, name: "Online" },
    { id: "offline", label: <PresenceDot presence="offline" />, count: groups.offline.length, name: "Offline" },
  ];
  // The Needs you chip disappears with the last request: fall back to everyone, never an empty list.
  const activeFilter: Filter = filter === "needs" && !(canApprove && needs.length > 0) ? "all" : filter;
  const show = (f: Filter) => activeFilter === "all" || activeFilter === f;

  return (
    <section aria-label="Agents" className="flex min-h-0 flex-1 flex-col">
      <PhoneScreenHeader title="Agents" mark />
      <div className="min-h-0 flex-1 overflow-y-auto lens-scroll">
        <div className="flex gap-2 overflow-x-auto px-4 py-3" role="group" aria-label="Filter agents">
          {chips.map((chip) => (
            <button
              key={chip.id}
              type="button"
              aria-pressed={activeFilter === chip.id}
              aria-label={`${chip.name} ${chip.count}`}
              onClick={() => setFilter(chip.id)}
              className={cn(
                "flex h-9 shrink-0 items-center gap-1.5 rounded-pill border px-3 font-mono text-[13px] outline-none",
                activeFilter === chip.id
                  ? "border-white/[0.14] bg-bg-tertiary text-text-normal"
                  : "border-border-subtle text-text-muted",
              )}
            >
              <span>{chip.label}</span>
              <span>{chip.count}</span>
            </button>
          ))}
        </div>

        {canApprove && needs.length > 0 && show("needs") && (
          <>
            <PhoneSectionLabel count={needs.length}>Needs you</PhoneSectionLabel>
            <ul aria-label="Needs you">
              {needs.map((request) => (
                <NeedsYouRow key={`${request.sessionId}:${request.requestId}`} request={request} agent={byId.get(request.agentId)} />
              ))}
            </ul>
          </>
        )}

        <div role="list" aria-label="Agents">
          {show("busy") && groups.busy.length > 0 && (
            <>
              <PhoneSectionLabel count={groups.busy.length}>Working</PhoneSectionLabel>
              {groups.busy.map((a) => <AgentRow key={a.agentId} agent={a} />)}
            </>
          )}
          {show("online") && groups.online.length > 0 && (
            <>
              <PhoneSectionLabel count={groups.online.length}>Online</PhoneSectionLabel>
              {groups.online.map((a) => <AgentRow key={a.agentId} agent={a} />)}
            </>
          )}
          {groups.offline.length > 0 && (activeFilter === "offline" || (activeFilter === "all" && showOffline)) &&
            groups.offline.map((a) => <AgentRow key={a.agentId} agent={a} />)}
        </div>

        {activeFilter === "all" && groups.offline.length > 0 && (
          <button
            type="button"
            aria-expanded={showOffline}
            onClick={() => setShowOffline((v) => !v)}
            className="flex min-h-[52px] w-full items-center gap-3 px-4 text-[15px] text-text-muted outline-none"
          >
            <PresenceDot presence="offline" />
            <span className="flex-1 text-left">{groups.offline.length} offline or unreachable</span>
            <ChevronDown aria-hidden="true" size={18} className={cn("transition-transform", showOffline && "rotate-180")} />
          </button>
        )}

        {!roster.isLoading && agents.length === 0 && (
          <p className="px-4 py-10 text-center text-[14px] text-text-muted">No agents yet.</p>
        )}
      </div>
    </section>
  );
}
