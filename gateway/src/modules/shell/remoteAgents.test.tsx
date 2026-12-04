// Remote agents (`name@node`) in the shell: the DM rail, the live-agents count and the
// new-channel member picker. Member rows are shaped like `GET /api/v1/members`.
import type { PropsWithChildren, ReactNode } from "react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { fireEvent, render, renderHook, screen, waitFor, within } from "@testing-library/react";
import {
  RouterProvider,
  createMemoryHistory,
  createRootRoute,
  createRoute,
  createRouter,
} from "@tanstack/react-router";
import { afterEach, describe, expect, it, vi } from "vitest";

import type { MemberRow } from "@shared/readView";
import { TooltipProvider } from "@shared/ui";

import { readFileSync } from "node:fs";
import { resolve } from "node:path";

import { NewThreadDialog } from "./NewThreadDialog";
import { Sidebar } from "./Sidebar/Sidebar";
import type { DmNavItem } from "./nav";
import { useAgentsLive, useDms, useNewThreadCandidates } from "./useShellNav";

const remote = (name: string, node: string, presence: string, agentId: string): MemberRow => ({
  name: `${name}@${node}`,
  sessionId: `s_${agentId}`,
  agentId,
  agent: "claude",
  kind: "trusted.agent",
  tier: "agent",
  presence,
  remote: true,
  node,
  remoteName: name,
});

const ROWS: MemberRow[] = [
  remote("claude", "box2", "unreachable", "a_claude"),
  { name: "ben", sessionId: "s_ben", agentId: "a_ben", agent: "codex", kind: "agent", presence: "online" },
  remote("codex", "box3", "offline", "a_codex"),
  { name: "zed", sessionId: "s_zed", agentId: "a_zed", agent: "claude", kind: "agent", presence: "offline" },
  remote("aria", "box2", "busy", "a_aria"),
  { name: "owner", sessionId: "s_owner", agentId: "a_owner", kind: "human", presence: "online" },
];

afterEach(() => {
  vi.unstubAllGlobals();
});

function wrapper({ children }: PropsWithChildren) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false, gcTime: 0 } } });
  return <QueryClientProvider client={client}>{children}</QueryClientProvider>;
}

function renderRouted(node: ReactNode) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const rootRoute = createRootRoute({
    component: () => (
      <QueryClientProvider client={client}>
        <TooltipProvider>{node}</TooltipProvider>
      </QueryClientProvider>
    ),
  });
  const stub = (path: string) =>
    createRoute({ getParentRoute: () => rootRoute, path, component: () => <div>{path}</div> });
  const router = createRouter({
    routeTree: rootRoute.addChildren([stub("/"), stub("/c/$channel"), stub("/dm/$agent"), stub("/pub"), stub("/admin")]),
    history: createMemoryHistory({ initialEntries: ["/"] }),
  });
  return render(<RouterProvider router={router as never} />);
}

describe("DM rail with remote agents", () => {
  it("keeps unreachable remote agents listed with their node, local first, remote by node", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => Response.json(ROWS)));
    const { result } = renderHook(() => ({ dms: useDms(), live: useAgentsLive() }), { wrapper });
    await waitFor(() => expect(result.current.dms.isSuccess).toBe(true));
    expect(result.current.dms.data?.map((d) => [d.name, d.presence, d.node])).toEqual([
      ["ben", "online", undefined],
      ["aria@box2", "busy", "box2"],
      ["claude@box2", "unreachable", "box2"],
    ]);
    // Live = can act now: ben + aria; the unreachable remote is listed but not counted.
    await waitFor(() => expect(result.current.live.data).toBe(2));
  });

  it("renders the node badge and the distinct unreachable mark in the rail", async () => {
    const dms: DmNavItem[] = [
      { id: "a_ben", agentId: "a_ben", name: "ben", kind: "agent", presence: "offline", kindLabel: "codex" },
      { id: "a_claude", agentId: "a_claude", name: "claude@box2", kind: "agent", presence: "unreachable",
        kindLabel: "claude", node: "box2" },
    ];
    renderRouted(<Sidebar dms={dms} />);
    const rail = await screen.findByRole("navigation", { name: "Primary" });
    const row = within(rail).getByText("claude@box2").closest("a")!;
    expect(within(row).getByLabelText("remote, node box2")).toBeInTheDocument();
    expect(within(row).getByRole("img", { name: "Unreachable" })).toBeInTheDocument();
    expect(row.getAttribute("title")).toContain("the link to box2 is down");
    expect(row.getAttribute("href")).toBe("/dm/a_claude");
    const local = within(rail).getByText("ben").closest("a")!;
    expect(within(local).getByRole("img", { name: "Offline" })).toBeInTheDocument();
    expect(within(local).queryByLabelText(/remote, node/)).not.toBeInTheDocument();
  });
});

describe("presence dot colours", () => {
  it("defines the bg-status-* utilities PresenceDot uses on the status tokens", () => {
    // Without these theme colours the rail dots render transparent.
    const tokensCss = readFileSync(resolve(__dirname, "../../shared/ui/tokens.css"), "utf8");
    const theme = tokensCss.slice(tokensCss.indexOf("@theme inline"));
    expect(theme).toMatch(/--color-status-online:\s*var\(--lens-online\)/);
    expect(theme).toMatch(/--color-status-busy:\s*var\(--lens-busy\)/);
    expect(theme).toMatch(/--color-status-offline:\s*var\(--lens-offline\)/);
  });
});

describe("long names in the DM rail and new-channel pills", () => {
  const LONG_NODE = "echo-fixture-086fd71d-with-a-very-long-node-suffix";

  it("shows a compact node icon and no kind label in the rail, never a truncated sliver", async () => {
    const dms: DmNavItem[] = [
      { id: "a_echo", agentId: "a_echo", name: `echo@${LONG_NODE}`, kind: "agent", presence: "online",
        kindLabel: "other", node: LONG_NODE },
      { id: "a_ben", agentId: "a_ben", name: "ben", kind: "agent", presence: "online", kindLabel: "claude" },
    ];
    renderRouted(<div style={{ width: 223 }}><Sidebar dms={dms} /></div>);
    const rail = await screen.findByRole("navigation", { name: "Primary" });
    const row = within(rail).getByText(`echo@${LONG_NODE}`).closest("a")!;
    const name = within(row).getByText(`echo@${LONG_NODE}`);
    expect(name).toHaveAttribute("data-member-name");
    expect(name.className).toContain("flex-[0_1_auto]");
    const badge = within(row).getByLabelText(`remote, node ${LONG_NODE}`);
    // Compact: icon only, fixed size, no node text that could truncate into a sliver.
    expect(badge).toHaveAttribute("data-compact");
    expect(badge.className).toContain("shrink-0");
    expect(badge.textContent).toBe("");
    expect(badge).toHaveAttribute("title", `Remote: echo@${LONG_NODE}`);
    expect(within(row).queryByText("other")).not.toBeInTheDocument();
    // A local row keeps its kind label at full size.
    const local = within(rail).getByText("ben").closest("a")!;
    const kind = within(local).getByText("claude");
    expect(kind.className).toContain("shrink-0");
    expect(kind.className).not.toContain("truncate");
  });

  it("lets a long remote pill truncate inside the dialog instead of overflowing", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => Response.json([])));
    renderRouted(
      <NewThreadDialog open onOpenChange={() => {}}
        candidates={[{ name: `test-mailbox@${LONG_NODE}`, node: LONG_NODE }]} />,
    );
    const dialog = await screen.findByRole("dialog");
    const pill = within(dialog).getByRole("button", { name: new RegExp(`test-mailbox@`) });
    expect(pill.className).toContain("max-w-full");
    const name = within(pill).getByText(`test-mailbox@${LONG_NODE}`);
    expect(name.className).toContain("flex-[0_1_auto]");
    expect(name).toHaveAttribute("title", `test-mailbox@${LONG_NODE}`);
  });
});

describe("new channel members with remote agents", () => {
  it("lists every remote agent, offline and unreachable included, after local DM targets", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => Response.json(ROWS)));
    const { result } = renderHook(() => useNewThreadCandidates(), { wrapper });
    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(result.current.data).toEqual([
      { name: "ben" },
      { name: "aria@box2", node: "box2" },
      { name: "claude@box2", node: "box2", unreachable: true },
      { name: "codex@box3", node: "box3" },
    ]);
  });

  it("shows remote pills with their node; an unreachable one cannot be picked; create errors show the reason", async () => {
    const posts: unknown[] = [];
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      if (init?.method === "POST") {
        posts.push(JSON.parse(String(init.body)));
        return Response.json(
          { error: { code: "peer_unreachable", message: "peer node box3 is currently unreachable; not delivered" } },
          { status: 503 },
        );
      }
      return Response.json(String(input).includes("/api/projects") ? { projects: [] } : []);
    }));
    renderRouted(
      <NewThreadDialog
        open
        onOpenChange={() => {}}
        candidates={[
          { name: "ben" },
          { name: "claude@box2", node: "box2", unreachable: true },
          { name: "codex@box3", node: "box3" },
        ]}
      />,
    );
    const dialog = await screen.findByRole("dialog");
    const unreachable = within(dialog).getByRole("button", { name: /claude@box2/ });
    expect(unreachable).toBeDisabled();
    expect(unreachable.getAttribute("title")).toContain("the link to box2 is down");
    expect(within(unreachable).getByLabelText("remote, node box2")).toBeInTheDocument();

    fireEvent.click(within(dialog).getByRole("button", { name: /codex@box3/ }));
    fireEvent.change(within(dialog).getByPlaceholderText("e.g. backend"), { target: { value: "remote" } });
    fireEvent.click(within(dialog).getByRole("button", { name: "Create channel" }));
    expect(await within(dialog).findByRole("alert")).toHaveTextContent(
      "Could not create the channel: peer node box3 is currently unreachable; not delivered",
    );
    expect(posts).toEqual([{ name: "remote", members: ["codex@box3"] }]);
  });
});
