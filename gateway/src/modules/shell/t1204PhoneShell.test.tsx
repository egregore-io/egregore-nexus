// T-1204: the phone layout is a responsive mode of AppShell. At phone widths it shows a bottom
// tab bar (Agents / Channels / Devices) and stack navigation; at desktop widths the three-column
// shell is unchanged.
import { afterEach, describe, expect, it, vi } from "vitest";
import { fireEvent, render, screen, waitFor, within } from "@testing-library/react";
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

function stubFetch(whoami: object) {
  const calls: Array<{ url: string; method: string; body?: string }> = [];
  vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input);
    calls.push({ url, method: init?.method ?? "GET", body: typeof init?.body === "string" ? init.body : undefined });
    if (url.startsWith("/api/v1/whoami")) return Response.json(whoami);
    if (url.startsWith("/api/v1/members")) return Response.json(MEMBERS);
    if (url.startsWith("/api/v1/threads")) return Response.json([{ name: "design", members: ["vega"], lastAt: 1 }]);
    if (url.startsWith("/api/v1/devices")) return Response.json(DEVICES);
    if (url.startsWith("/api/v1/sessions/s_neon/acp-requests/req_1/respond")) return Response.json({ ok: true });
    if (url.startsWith("/api/v1/sessions/s_neon/acp-requests")) return Response.json(PERMISSION);
    if (/\/api\/v1\/sessions\/[^/]+\/acp-requests/.test(url)) return Response.json({ items: [] });
    if (url.startsWith("/api/v1/projects")) return Response.json([]);
    return Response.json([]);
  }));
  return calls;
}

function renderShell(initialPath = "/") {
  const rootRoute = createRootRoute({
    component: () => (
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
  const routeTree = rootRoute.addChildren([
    stub("/"), stub("/members"), stub("/admin"), stub("/pub"), stub("/search"),
    stub("/c/$channel"), dm,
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
});
