// AppShell — the overall operator frame (web console).
//
// Layout: a sticky TopBar across the top, then a
// three-column shell grid — [ rail (Sidebar) | main pane (router Outlet) |
// context panel ]. Grid widths come from the `--rail-w` / `--ctx-w` / `--top-h`
// tokens so a theme can re-scale the frame. The shell holds no business logic.
//
// Feature views render their pane into <main> via the Outlet and (optionally)
// publish their right-panel content into the context <aside> via the context
// slot — the host exposes its inner node and routes portal into it.
//
// The TopBar + Sidebar are fed LIVE read-view data (real threads/members/projects/
// whoami) via `useShellNav` over the public REST API + TanStack Query — no seed.
// They stay presentational (props in); this is the live container that wires them.
import { useQueryClient } from "@tanstack/react-query";
import { Outlet, useNavigate, useRouterState } from "@tanstack/react-router";
import { useEffect, useState } from "react";
import type { ReactNode } from "react";

import { useActiveProject, useSetActiveProject } from "@app/activeProject";
import { useApplyAppearance } from "@app/applyAppearance";
import { logoutDeviceSession } from "@app/deviceAuth";
import { useCurrentIdentity } from "@app/identity";
import { useProjectGroups } from "@app/projects";
import { useCollapsed, useTogglePanel } from "@app/uiPrefs";
import { historyIndexOf, setPhoneListIndex, useIsPhone } from "@app/viewport";
import { useNeedsYou } from "@modules/pane/liveData";

import { ContextPanelHost } from "./ContextPanelHost";
import { ContextSlotProvider } from "./contextSlot";
import { NewThreadDialog } from "./NewThreadDialog";
import { SettingsModal } from "./SettingsModal";
import { Sidebar } from "./Sidebar/Sidebar";
import { TopBar } from "./TopBar";
import { LogDrawer } from "./LogDrawer";
import { InteractionLogger } from "./InteractionLogger";
import { useThreadNotifications } from "./useThreadNotifications";
import { PhoneAgents, useCanApprove } from "./phone/PhoneAgents";
import { PhoneChannels } from "./phone/PhoneChannels";
import { PhoneDevices, useWaitingDeviceCount } from "./phone/PhoneDevices";
import { PhoneTabBar, type PhoneTab } from "./phone/PhoneParts";
import {
  useAgentsLive,
  useChannels,
  useDms,
  useMe,
  useNewThreadCandidates,
  useRosterEvents,
  useTeams,
} from "./useShellNav";

export interface AppShellProps {
  /** Override the routed Outlet (used by tests). */
  children?: ReactNode;
}

/** Routes that open as a pushed screen on the phone (no tab bar, a back button in the header). */
const PUSHED_ROUTE = /^\/(dm|c|agent)\//;

/**
 * The phone layout (below 640 px): one screen at a time. List routes show the active tab
 * (Agents / Channels / Devices) over the bottom tab bar; conversation routes are pushed screens
 * whose header carries Back. Same data hooks and routes as the desktop shell.
 */
function PhoneShell({
  children,
  channels,
  channelsLoading,
}: {
  children?: ReactNode;
  channels: ReturnType<typeof useChannels>["data"];
  channelsLoading: boolean;
}) {
  const pathname = useRouterState({ select: (state) => state.location.pathname });
  const navigate = useNavigate();
  const [tab, setTab] = useState<PhoneTab>(() => (pathname.startsWith("/admin") ? "devices" : "agents"));
  const canApprove = useCanApprove();
  const needsYou = useNeedsYou(canApprove).length;
  const waitingDevices = useWaitingDeviceCount();
  const pushed = PUSHED_ROUTE.test(pathname);
  const historyIndex = useRouterState({ select: (state) => historyIndexOf(state.location.state) });
  // While a list screen is showing, it is the base a pushed conversation returns to.
  useEffect(() => {
    if (!pushed) setPhoneListIndex(historyIndex);
  }, [pushed, historyIndex]);
  // A direct link into a conversation has no list underneath it.
  useEffect(() => {
    if (pushed && historyIndex === 0) setPhoneListIndex(null);
  }, [pushed, historyIndex]);

  return (
    <div
      data-layout="phone"
      className="flex h-[100dvh] min-h-0 w-full flex-col overflow-hidden bg-bg-primary text-text-read"
    >
      <main className="flex min-h-0 flex-1 flex-col overflow-hidden" aria-label={pushed ? "Conversation" : undefined}>
        {pushed ? (children ?? <Outlet />) : tab === "agents" ? (
          <PhoneAgents />
        ) : tab === "channels" ? (
          <PhoneChannels channels={channels ?? []} loading={channelsLoading} />
        ) : (
          <PhoneDevices />
        )}
      </main>
      {!pushed && (
        <PhoneTabBar
          active={tab}
          badges={{ agents: needsYou, devices: waitingDevices }}
          onSelect={(next) => {
            setTab(next);
            if (pathname !== "/") void navigate({ to: "/" });
          }}
        />
      )}
    </div>
  );
}

export function AppShell({ children }: AppShellProps) {
  const isPhone = useIsPhone();
  const [contextNode, setContextNode] = useState<HTMLElement | null>(null);
  const [settingsOpen, setSettingsOpen] = useState(false);
  const [newThreadOpen, setNewThreadOpen] = useState(false);

  // Collapse state (persisted via uiPrefs zustand store).
  const railCollapsed = useCollapsed("rail");
  const ctxCollapsed = useCollapsed("ctx");
  const togglePanel = useTogglePanel();

  // Re-apply persisted appearance tokens to the document on mount (so
  // remembered values survive navigation / page refresh).
  useApplyAppearance();

  // Native browser toasts when a subscribed thread gains a message while the
  // tab is hidden/unfocused (rides the polled threads read-view; inert unless
  // Notification.permission is already "granted").
  useThreadNotifications();

  // Active project GROUP (persisted; null = "All threads"). A project is a console-only grouping
  // of threads owned by the console — see `@app/projects`.
  const activeProject = useActiveProject();
  const setActiveProject = useSetActiveProject();

  // Live SSE roster/presence invalidation (keeps the 30s poll as fallback).
  useRosterEvents();

  // Live read-view → the rail + top-bar IA (real data; empty/loading otherwise).
  const channels = useChannels();
  const dms = useDms();
  const groups = useProjectGroups();
  const me = useMe();
  const identity = useCurrentIdentity();
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  const agentsLive = useAgentsLive();
  const teams = useTeams();
  const navLoading = channels.isLoading || dms.isLoading;
  const devicePrincipal = identity.data?.devicePrincipal;

  async function handleSignOutDevice() {
    await logoutDeviceSession().catch(() => undefined);
    queryClient.clear();
    void navigate({ to: "/login", search: { mode: "device" } as never });
  }

  // Switcher rows come from the gateway project groups (console-only).
  const switcherProjects = (groups.data ?? []).map((g) => ({
    projectId: g.id,
    name: g.name,
    presence: "online" as const,
  }));
  const activeGroup = activeProject
    ? groups.data?.find((g) => g.id === activeProject)
    : undefined;
  // Filter the channel rail to the active group's members; "All" shows every thread. If the active
  // group id no longer exists (deleted), fall through to "All" rather than hiding everything.
  const allChannels = channels.data ?? [];
  const visibleChannels = activeGroup
    ? allChannels.filter((c) => activeGroup.threads.includes(c.name))
    : allChannels;
  const newThreadCandidates = useNewThreadCandidates();

  // Keyboard shortcuts: "[" toggles the rail, "]" toggles the context panel.
  // Guard: do not fire while typing in input/textarea/select or contenteditable.
  useEffect(() => {
    function onKey(e: KeyboardEvent) {
      if (e.key !== "[" && e.key !== "]") return;
      if (e.metaKey || e.ctrlKey || e.altKey) return;
      const t = e.target as HTMLElement | null;
      if (
        t &&
        (t.isContentEditable || (t.matches && t.matches("input, textarea, select")))
      )
        return;
      e.preventDefault();
      togglePanel(e.key === "[" ? "rail" : "ctx");
    }
    document.addEventListener("keydown", onKey);
    return () => document.removeEventListener("keydown", onKey);
  }, [togglePanel]);

  // Compute grid template — collapsed column becomes "0" so the grid tracks
  // vanish without touching the rail/ctx render tree.
  const railW = railCollapsed ? "0" : "var(--rail-w)";
  const ctxW = ctxCollapsed ? "0" : "var(--ctx-w)";

  if (isPhone) {
    return (
      <ContextSlotProvider node={null}>
        <PhoneShell channels={visibleChannels} channelsLoading={channels.isLoading}>
          {children}
        </PhoneShell>
        <InteractionLogger />
      </ContextSlotProvider>
    );
  }

  return (
    <div className="flex h-screen min-h-0 w-full flex-col overflow-hidden bg-bg-primary text-text-read">
      <TopBar
        agentsLive={agentsLive.data ?? 0}
        projects={switcherProjects}
        activeProjectId={activeProject ?? undefined}
        onSelectProject={(id) => setActiveProject(id || null)}
        railCollapsed={railCollapsed}
        onToggleRail={() => togglePanel("rail")}
        ctxCollapsed={ctxCollapsed}
        onToggleCtx={() => togglePanel("ctx")}
        devicePrincipal={devicePrincipal}
        deviceName={identity.data?.name}
        onSignOutDevice={devicePrincipal ? () => { void handleSignOutDevice(); } : undefined}
      />
      <div
        className="grid min-h-0 flex-1"
        style={{ gridTemplateColumns: `${railW} minmax(0, 1fr) ${ctxW}` }}
      >
        {!railCollapsed && (
          <Sidebar
            channels={visibleChannels}
            dms={dms.data ?? []}
            teams={teams}
            me={me.data}
            loading={navLoading}
            onSettings={() => setSettingsOpen(true)}
            onCreateChannel={() => setNewThreadOpen(true)}
            projects={switcherProjects.map((p) => ({ id: p.projectId, name: p.name }))}
            isDevicePrincipal={Boolean(devicePrincipal)}
          />
        )}
        <ContextSlotProvider node={contextNode}>
          {/* Explicit columns: with the rail collapsed the Sidebar is not rendered, and grid
              auto-placement used to drop the conversation into the 0-width rail track and the
              context panel into the wide middle track (chat gone, right side blank). */}
          <main
            className="flex min-w-0 flex-col overflow-hidden bg-bg-primary"
            style={{ gridColumn: "2" }}
            aria-label="Conversation"
          >
            {children ?? <Outlet />}
          </main>
          {!ctxCollapsed && <ContextPanelHost onNode={setContextNode} gridColumn="3" />}
        </ContextSlotProvider>
      </div>

      <LogDrawer />
      <InteractionLogger />
      <SettingsModal open={settingsOpen} onOpenChange={setSettingsOpen} />
      <NewThreadDialog
        open={newThreadOpen}
        onOpenChange={setNewThreadOpen}
        candidates={newThreadCandidates.data ?? []}
        activeProjectName={activeGroup?.name}
      />
    </div>
  );
}
