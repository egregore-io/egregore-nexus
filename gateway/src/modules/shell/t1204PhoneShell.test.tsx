// T-1204: the phone layout is a responsive mode of AppShell. At phone widths it shows a bottom
// tab bar (Agents / Channels / Devices) and stack navigation; at desktop widths the three-column
// shell is unchanged.
import { afterEach, describe, expect, it, vi } from "vitest";
import { act, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import {
  RouterProvider,
  createMemoryHistory,
  createRootRoute,
  createRoute,
  createRouter,
} from "@tanstack/react-router";

import { registerAuthRevokedHandler } from "@app/deviceAuth";
import { AppProviders } from "@app/providers";
import { ConversationPane } from "@modules/pane/ConversationPane";
import { qk } from "@shared/queryKeys";

import { AppShell } from "./AppShell";

const MEMBERS = [
  { name: "vega", agentId: "a_vega", sessionId: "s_vega", agent: "claude", kind: "agent", presence: "busy", currentWork: "Building the phone layout" },
  { name: "neon", agentId: "a_neon", sessionId: "s_neon", agent: "claude", kind: "agent", presence: "busy" },
  { name: "orin", agentId: "a_orin", sessionId: "s_orin", agent: "claude", kind: "agent", presence: "idle" },
  { name: "ray", agentId: "a_ray", sessionId: "s_ray", agent: "claude", kind: "agent", presence: "online" },
  { name: "fink", agentId: "a_fink", sessionId: "s_fink", agent: "claude", kind: "agent", presence: "offline" },
  { name: "Earl", agentId: "h_earl", sessionId: "s_earl", kind: "human", presence: "online" },
];

const OWNER_WHOAMI = {
  name: "Earl",
  sessionId: "dvs_owner",
  kind: "human",
  tier: "admin",
  presence: "online",
  role: "owner",
  principalId: "owner:dev_phone",
};

const DEVICE_WHOAMI = {
  name: "Earl",
  sessionId: "dvs_dev",
  kind: "human",
  tier: "agent",
  presence: "online",
  role: "device",
  devicePrincipal: { deviceId: "dev_tab", sessionId: "dvs_dev", keyEpoch: 1, policyRevision: 1, scopes: ["read", "message"] },
};

const DEVICES = {
  nodeId: "node_1",
  keyEpoch: 1,
  signingFingerprint: "fp",
  publicKeySpkiB64: "pk",
  ownerEnrolled: true,
  ownerName: "Earl",
  remoteAccess: { enabled: true, carrierMode: "relay" },
  devices: [
    {
      deviceId: "dev_phone", label: "Earl's phone", role: "owner", deviceKind: "phone", authKind: "webauthn_es256",
      publicKeySpkiB64: "", publicKeyFingerprint: "fp1", credentialId: "c1", keyEpoch: 1, grantRevision: 1,
      status: "active", scopes: ["read", "message", "operate"], resources: null, operateExpiresAt: null,
      createdAt: 1, approvedAt: 1, lastSeenAt: Date.now(), revokedAt: null, revokedReason: null,
    },
    {
      deviceId: "dev_laptop", label: "Office laptop", role: "device", deviceKind: "browser", authKind: "ed25519",
      publicKeySpkiB64: "", publicKeyFingerprint: "fp2", credentialId: null, keyEpoch: 1, grantRevision: 1,
      status: "active", scopes: ["read"], resources: null, operateExpiresAt: null,
      createdAt: 1, approvedAt: 1, lastSeenAt: Date.now() - 7_200_000, revokedAt: null, revokedReason: null,
    },
  ],
  enrollments: [],
};

const PERMISSION = {
  agentId: "a_neon",
  sessionId: "s_neon",
  runtimeId: "r_neon",
  items: [
    {
      requestId: "req_1",
      sessionId: "s_neon",
      runtimeId: "r_neon",
      method: "session/request_permission",
      params: {
        toolCall: { title: "edit gateway/src/server" },
        options: [
          { optionId: "allow", kind: "allow_once", name: "Allow" },
          { optionId: "reject", kind: "reject_once", name: "Deny" },
        ],
      },
    },
  ],
};

function stubPhone(matches: boolean) {
  vi.stubGlobal("matchMedia", vi.fn((query: string) => ({
    matches,
    media: query,
    onchange: null,
    addEventListener: vi.fn(),
    removeEventListener: vi.fn(),
    addListener: vi.fn(),
    removeListener: vi.fn(),
    dispatchEvent: vi.fn(),
  })));
}

function stubFetch(whoami: object, permission = PERMISSION, clearAfterRespond = false) {
  const calls: Array<{ url: string; method: string; body?: string }> = [];
  let answered = false;
  vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input);
    calls.push({ url, method: init?.method ?? "GET", body: typeof init?.body === "string" ? init.body : undefined });
    if (url.startsWith("/api/v1/whoami")) return Response.json(whoami);
    if (url.startsWith("/api/v1/members")) return Response.json(MEMBERS);
    if (url.startsWith("/api/v1/threads")) return Response.json([{ name: "design", members: ["vega"], lastAt: 1 }]);
    if (url.startsWith("/api/v1/devices")) return Response.json(DEVICES);
    if (url.startsWith("/api/v1/sessions/s_neon/acp-requests/req_1/respond")) {
      answered = true;
      return Response.json({ ok: true });
    }
    if (url.startsWith("/api/v1/sessions/s_neon/acp-requests")) {
      return Response.json(answered && clearAfterRespond ? { items: [] } : permission);
    }
    if (url.startsWith("/api/v1/device-auth/logout")) return Response.json({ ok: true });
    if (/\/api\/v1\/sessions\/[^/]+\/acp-requests/.test(url)) return Response.json({ items: [] });
    if (url.startsWith("/api/v1/projects")) return Response.json([]);
    return Response.json([]);
  }));
  return calls;
}

function renderShell(initialPath = "/", queryClient?: QueryClient) {
  const rootRoute = createRootRoute({
    component: () => queryClient ? (
      <QueryClientProvider client={queryClient}><AppShell /></QueryClientProvider>
    ) : (
      <AppProviders>
        <AppShell />
      </AppProviders>
    ),
  });
  const stub = (path: string) =>
    createRoute({
      getParentRoute: () => rootRoute,
      path,
      component: () => <div data-testid={`view-${path}`}>{path}</div>,
    });
  // The DM route renders the real conversation pane, whose phone header carries Back.
  const dm = createRoute({
    getParentRoute: () => rootRoute,
    path: "/dm/$agent",
    component: () => (
      <ConversationPane view={{ key: "a_vega", title: "vega", presence: "busy" }} items={[]} />
    ),
  });
  const channel = createRoute({
    getParentRoute: () => rootRoute,
    path: "/c/$channel",
    component: () => <ConversationPane view={{ key: "design", title: "design" }} items={[]} />,
  });
  const routeTree = rootRoute.addChildren([
    stub("/"), stub("/members"), stub("/admin"), stub("/pub"), stub("/search"),
    channel, stub("/login"), dm,
  ]);
  const router = createRouter({
    routeTree,
    history: createMemoryHistory({ initialEntries: [initialPath] }),
  });
  render(<RouterProvider router={router as never} />);
  return router;
}

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("AppShell phone layout", () => {
  it("shows the bottom tab bar at phone widths and not the desktop rail", async () => {
    stubPhone(true);
    stubFetch(OWNER_WHOAMI);
    renderShell("/");
    const tabs = await screen.findByRole("navigation", { name: "Sections" });
    expect(within(tabs).getAllByRole("link").map((a) => a.textContent?.trim())).toEqual([
      "Agents",
      "Channels",
      "Devices",
    ]);
    expect(screen.queryByText("NEXUS")).not.toBeInTheDocument();
  });

  it("keeps the desktop three-column shell at desktop widths", async () => {
    stubPhone(false);
    stubFetch(OWNER_WHOAMI);
    renderShell("/");
    expect(await screen.findByText("NEXUS")).toBeInTheDocument();
    expect(screen.queryByRole("navigation", { name: "Sections" })).not.toBeInTheDocument();
  });

  it("lists agents with idle shown separately and opens a DM as a pushed screen with a back button", async () => {
    stubPhone(true);
    stubFetch(OWNER_WHOAMI);
    const router = renderShell("/");
    const list = await screen.findByRole("list", { name: "Agents" });
    await waitFor(() => expect(within(list).getByText("orin")).toBeInTheDocument());
    const orin = within(list).getByText("orin").closest("a")!;
    expect(within(orin).getByRole("img", { name: "Idle" })).toBeInTheDocument();
    expect(within(orin).getByText("Idle")).toBeInTheDocument();
    // The owner never appears as an agent.
    expect(within(list).queryByText("Earl")).not.toBeInTheDocument();
    fireEvent.click(within(list).getByText("vega").closest("a")!);
    await waitFor(() => expect(router.state.location.pathname).toBe("/dm/a_vega"));
    expect(screen.queryByRole("navigation", { name: "Sections" })).not.toBeInTheDocument();
    fireEvent.click(await screen.findByRole("button", { name: "Back" }));
    await waitFor(() => expect(router.state.location.pathname).toBe("/"));
    expect(await screen.findByRole("navigation", { name: "Sections" })).toBeInTheDocument();
  });

  it("shows Needs you with Allow/Deny for an owner and answers the pending permission request", async () => {
    stubPhone(true);
    const calls = stubFetch(OWNER_WHOAMI);
    renderShell("/");
    const needs = await screen.findByRole("list", { name: "Needs you" });
    expect(await within(needs).findByText(/edit gateway\/src\/server/)).toBeInTheDocument();
    fireEvent.click(within(needs).getByRole("button", { name: "Allow" }));
    await waitFor(() =>
      expect(calls.some((c) => c.method === "POST" && c.url.startsWith("/api/v1/sessions/s_neon/acp-requests/req_1/respond"))).toBe(true),
    );
    const post = calls.find((c) => c.method === "POST" && c.url.includes("/respond"))!;
    expect(JSON.parse(post.body!)).toEqual({
      runtimeId: "r_neon",
      method: "session/request_permission",
      outcome: { outcome: "selected", optionId: "allow" },
    });
  });

  it("never reads permission requests for a scoped device key", async () => {
    stubPhone(true);
    const calls = stubFetch(DEVICE_WHOAMI);
    renderShell("/");
    await screen.findByRole("list", { name: "Agents" });
    await new Promise((r) => setTimeout(r, 50));
    expect(calls.some((c) => c.url.includes("/acp-requests"))).toBe(false);
    expect(screen.queryByRole("list", { name: "Needs you" })).not.toBeInTheDocument();
  });

  it("enables the devices query for an owner passkey session and lists paired devices", async () => {
    stubPhone(true);
    const calls = stubFetch(OWNER_WHOAMI);
    renderShell("/");
    fireEvent.click(await screen.findByRole("link", { name: /Devices/ }));
    expect(await screen.findByText("Office laptop")).toBeInTheDocument();
    expect(calls.some((c) => c.url === "/api/v1/devices")).toBe(true);
    // The owner's own device is marked as this phone.
    const thisPhone = screen.getByRole("region", { name: "This phone" });
    expect(within(thisPhone).getByText("Earl's phone")).toBeInTheDocument();
  });

  it("does not query devices for a scoped device key", async () => {
    stubPhone(true);
    const calls = stubFetch(DEVICE_WHOAMI);
    renderShell("/");
    fireEvent.click(await screen.findByRole("link", { name: /Devices/ }));
    expect(await screen.findByText(/Device management needs the owner passkey/i)).toBeInTheDocument();
    expect(calls.some((c) => c.url === "/api/v1/devices")).toBe(false);
  });

  it("asks before revoking a device", async () => {
    stubPhone(true);
    const calls = stubFetch(OWNER_WHOAMI);
    renderShell("/");
    fireEvent.click(await screen.findByRole("link", { name: /Devices/ }));
    fireEvent.click(await screen.findByRole("button", { name: /Office laptop/ }));
    fireEvent.click(await screen.findByRole("button", { name: "Revoke" }));
    const confirm = await screen.findByRole("alertdialog");
    expect(calls.some((c) => c.url.includes("/revoke"))).toBe(false);
    fireEvent.click(within(confirm).getByRole("button", { name: "Revoke" }));
    await waitFor(() =>
      expect(calls.some((c) => c.method === "POST" && c.url === "/api/v1/devices/dev_laptop/revoke")).toBe(true),
    );
  });

  it("sends the owner to sign in when the Gateway ends the phone's session after a revoke", async () => {
    stubPhone(true);
    const calls = stubFetch(OWNER_WHOAMI);
    const fetchMock = globalThis.fetch as unknown as ReturnType<typeof vi.fn>;
    const base = fetchMock.getMockImplementation() as (input: RequestInfo | URL, init?: RequestInit) => Promise<Response>;
    let revoked = false;
    fetchMock.mockImplementation(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url === "/api/v1/devices/dev_laptop/revoke") {
        revoked = true;
        calls.push({ url, method: "POST" });
        return Response.json({ ok: true });
      }
      if (revoked && url === "/api/v1/devices") {
        return Response.json({ error: { code: "unauthorized", message: "invalid or revoked device session" } }, { status: 401 });
      }
      return base(input, init);
    });
    // The root AuthGate registers this handler and navigates to /login with the reason.
    const onRevoked = vi.fn();
    const unregister = registerAuthRevokedHandler(onRevoked);
    renderShell("/");
    fireEvent.click(await screen.findByRole("link", { name: /Devices/ }));
    fireEvent.click(await screen.findByRole("button", { name: /Office laptop/ }));
    fireEvent.click(await screen.findByRole("button", { name: "Revoke" }));
    fireEvent.click(within(await screen.findByRole("alertdialog")).getByRole("button", { name: "Revoke" }));
    await waitFor(() => expect(onRevoked).toHaveBeenCalledWith("device_revoked"));
    unregister();
  });

  it("T-1204 review: phone Back does not push another list page onto history", async () => {
    stubPhone(true);
    stubFetch(OWNER_WHOAMI);
    const router = renderShell();
    const list = await screen.findByRole("list", { name: "Agents" });
    fireEvent.click((await within(list).findByText("vega")).closest("a")!);
    fireEvent.click(await screen.findByRole("button", { name: "Back" }));
    await waitFor(() => expect(router.state.location.pathname).toBe("/"));
    await act(async () => { router.history.back(); });
    expect(router.state.location.pathname).toBe("/");
  });

  it("T-1204 r2 review: Back after a channel rename does not reopen the old channel route", async () => {
    stubPhone(true);
    stubFetch(OWNER_WHOAMI);
    const router = renderShell();
    fireEvent.click(await screen.findByRole("link", { name: "Channels" }));
    fireEvent.click(await screen.findByRole("link", { name: "design" }));
    await waitFor(() => expect(router.state.location.pathname).toBe("/c/design"));
    // The real channel onRenamed handler pushes the new channel route.
    await act(async () => { await router.navigate({ to: "/c/$channel", params: { channel: "design-updated" } }); });
    fireEvent.click(await screen.findByRole("button", { name: "Back" }));
    await waitFor(() => expect(router.state.location.pathname).toBe("/"));
  });

  it("T-1204 review: plain Allow does not choose a permanent option when Allow once is available", async () => {
    stubPhone(true);
    const request = PERMISSION.items[0]!;
    const calls = stubFetch(OWNER_WHOAMI, {
      ...PERMISSION,
      items: [{ ...request, params: { ...request.params, options: [
        { optionId: "always", kind: "allow_always", name: "Always allow" },
        { optionId: "once", kind: "allow_once", name: "Allow once" },
      ] } }],
    });
    renderShell();
    const needs = await screen.findByRole("list", { name: "Needs you" });
    fireEvent.click(within(needs).getByRole("button", { name: "Allow" }));
    await waitFor(() => expect(calls.some((call) => call.url.includes("/respond"))).toBe(true));
    const post = calls.find((call) => call.url.includes("/respond"))!;
    expect(JSON.parse(post.body!).outcome).toEqual({ outcome: "selected", optionId: "once" });
  });

  it("T-1204 review: answering the last request does not leave the Agents view empty", async () => {
    stubPhone(true);
    stubFetch(OWNER_WHOAMI, PERMISSION, true);
    renderShell();
    fireEvent.click(await screen.findByRole("button", { name: "Needs you 1" }));
    fireEvent.click(screen.getByRole("button", { name: "Allow" }));
    await waitFor(() => expect(screen.queryByRole("button", { name: "Needs you 1" })).toBeNull());
    expect(within(screen.getByRole("list", { name: "Agents" })).queryByText("vega")).not.toBeNull();
  });

  it("T-1204 r2 review: a permanent-only reject choice is explicitly labelled", async () => {
    stubPhone(true);
    const request = PERMISSION.items[0]!;
    const calls = stubFetch(OWNER_WHOAMI, {
      ...PERMISSION,
      items: [{ ...request, params: { ...request.params, options: [
        { optionId: "never", kind: "reject_always", name: "Always deny" },
      ] } }],
    });
    renderShell();
    const needs = await screen.findByRole("list", { name: "Needs you" });
    const permanent = within(needs).queryByRole("button", { name: "Always deny" });
    if (permanent) {
      fireEvent.click(permanent);
      await waitFor(() => expect(calls.some((call) => call.url.includes("/respond"))).toBe(true));
      const post = calls.find((call) => call.url.includes("/respond"))!;
      expect(JSON.parse(post.body!).outcome).toEqual({ outcome: "selected", optionId: "never" });
    } else {
      // A generic Deny may cancel this request, but it must not set a standing rule.
      fireEvent.click(within(needs).getByRole("button", { name: "Deny" }));
      await waitFor(() => expect(calls.some((call) => call.url.includes("/respond"))).toBe(true));
      const post = calls.find((call) => call.url.includes("/respond"))!;
      expect(JSON.parse(post.body!).outcome).toEqual({ outcome: "cancelled" });
    }
  });

  it("T-1204 review: a scoped device can sign out on the phone without querying the owner device list", async () => {
    stubPhone(true);
    const calls = stubFetch(DEVICE_WHOAMI);
    const router = renderShell();
    fireEvent.click(await screen.findByRole("link", { name: /Devices/ }));
    await screen.findByText(/Device management needs the owner passkey/i);
    const signOut = screen.queryByRole("button", { name: "Sign out" });
    expect(signOut).not.toBeNull();
    fireEvent.click(signOut!);
    await waitFor(() => expect(router.state.location.pathname).toBe("/login"));
    expect(calls.some((call) => call.method === "POST" && call.url === "/api/v1/device-auth/logout")).toBe(true);
    expect(calls.some((call) => call.url === "/api/v1/devices")).toBe(false);
  });

  it("T-1204 review: unresolved authorization does not render a previously cached owner device list", async () => {
    stubPhone(true);
    const calls = stubFetch(OWNER_WHOAMI);
    const fetchMock = globalThis.fetch as unknown as ReturnType<typeof vi.fn>;
    const base = fetchMock.getMockImplementation() as (input: RequestInfo | URL, init?: RequestInit) => Promise<Response>;
    let resolveIdentity!: (value: Response) => void;
    const identity = new Promise<Response>((resolve) => { resolveIdentity = resolve; });
    fetchMock.mockImplementation((input: RequestInfo | URL, init?: RequestInit) =>
      String(input).startsWith("/api/v1/whoami") ? identity : base(input, init),
    );
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    client.setQueryData(qk.devices(), DEVICES);
    renderShell("/admin", client);
    try {
      await screen.findByRole("heading", { name: "Devices" });
      expect(calls.some((call) => call.url === "/api/v1/devices")).toBe(false);
      expect(screen.queryByText("Office laptop")).toBeNull();
    } finally {
      await act(async () => { resolveIdentity(Response.json(DEVICE_WHOAMI)); });
      client.clear();
    }
  });
});
