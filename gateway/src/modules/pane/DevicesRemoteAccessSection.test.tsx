import type { PropsWithChildren } from "react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";

import type { DevicesOverviewDto } from "@shared/readView";
import { DevicesRemoteAccessSection } from "./DevicesRemoteAccessSection";

function makeWrapper() {
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false, gcTime: 0 } },
  });
  return ({ children }: PropsWithChildren) => (
    <QueryClientProvider client={client}>{children}</QueryClientProvider>
  );
}

describe("DevicesRemoteAccessSection", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it("shows a local-only notice when signed in as a device principal", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = String(input);
        if (url === "/api/v1/whoami") {
          return Response.json({
            name: "Owner Phone",
            sessionId: "dvs_1",
            kind: "human",
            tier: "agent",
            presence: "online",
            devicePrincipal: {
              deviceId: "dev_1",
              sessionId: "dvs_1",
              keyEpoch: 1,
              policyRevision: 1,
              scopes: ["read"],
            },
          });
        }
        return Response.json({ error: { code: "forbidden", message: "local only" } }, { status: 403 });
      }),
    );

    const Wrapper = makeWrapper();
    render(
      <Wrapper>
        <DevicesRemoteAccessSection />
      </Wrapper>,
    );

    expect(
      await screen.findByText(/Owner device management and Remote Access settings require local host access/i),
    ).toBeInTheDocument();
  });

  it("renders Remote Access policy, issues pairing QR modal, approves pending devices, updates grants, and revokes devices", async () => {
    const calls: Array<{ url: string; method: string; body?: unknown }> = [];
    let overviewState: DevicesOverviewDto = {
      nodeId: "node-local-1",
      keyEpoch: 1,
      signingFingerprint: "abcd".repeat(16),
      publicKeySpkiB64: "MCowBQYDK2VwAyEAtest",
      remoteAccess: {
        enabled: true,
        carrierMode: "proxy",
        publicUrl: "https://node.example.com",
        relayUrl: null,
        policyRevision: 2,
        updatedAt: 1_700_000_000_000,
      },
      devices: [
        {
          deviceId: "dev_active_1",
          label: "Work Browser",
          deviceKind: "browser" as const,
          authKind: "webauthn_es256" as const,
          publicKeySpkiB64: "spki",
          publicKeyFingerprint: "ef".repeat(32),
          credentialId: null,
          keyEpoch: 1,
          grantRevision: 1,
          status: "active" as const,
          scopes: ["read" as const],
          resources: {
            agentIds: [],
            threadIds: [],
            projectIds: [],
            operateActions: [],
            denyAgentIds: [],
            denyThreadIds: [],
          },
          operateExpiresAt: null,
          createdAt: 1_700_000_000_000,
          approvedAt: 1_700_000_001_000,
          lastSeenAt: Date.now() - 30_000,
          revokedAt: null,
          revokedReason: null,
        },
      ],
      enrollments: [
        {
          enrollmentId: "denr_claimed_1",
          confirmationCode: "512-890",
          label: "New Phone",
          deviceKind: "phone" as const,
          authKind: "ed25519" as const,
          publicKeyFingerprint: "12".repeat(32),
          credentialId: null,
          status: "claimed" as const,
          expiresAt: Date.now() + 120_000,
          createdAt: 1_700_000_000_000,
          claimedAt: 1_700_000_010_000,
          resolvedAt: null,
          approvedDeviceId: null,
        },
      ],
    };

    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = String(input);
        const method = (init?.method ?? "GET").toUpperCase();
        const body = init?.body ? JSON.parse(String(init.body)) : undefined;
        calls.push({ url, method, body });

        if (url === "/api/v1/whoami") {
          return Response.json({
            name: "owner",
            sessionId: "local-operator",
            kind: "human",
            tier: "admin",
            presence: "online",
          });
        }
        if (url === "/api/v1/devices" && method === "GET") {
          return Response.json(overviewState);
        }
        if (url === "/api/v1/admin/settings/remote-access" && method === "PUT") {
          overviewState = {
            ...overviewState,
            remoteAccess: {
              ...overviewState.remoteAccess,
              enabled: Boolean(body.enabled),
              carrierMode: body.carrierMode,
              publicUrl: body.publicUrl,
              relayUrl: body.relayUrl,
              policyRevision: overviewState.remoteAccess.policyRevision + 1,
            },
          };
          return Response.json(overviewState.remoteAccess);
        }
        if (url === "/api/v1/devices/enrollments" && method === "POST") {
          return Response.json(
            {
              enrollmentId: "denr_modal_1",
              pairingCode: "nx_pair_modal_secret",
              confirmationCode: "304-991",
              expiresAt: Date.now() + 600_000,
              createdAt: Date.now(),
              qrPayload: {
                version: 1,
                nodeId: "node-local-1",
                keyEpoch: 1,
                signingFingerprint: "abcd".repeat(16),
                publicKeySpkiB64: "MCowBQYDK2VwAyEAtest",
                enrollmentId: "denr_modal_1",
                pairingCode: "nx_pair_modal_secret",
                confirmationCode: "304-991",
                expiresAt: Date.now() + 600_000,
                publicUrl: "https://node.example.com",
                nodeSignature: "sig_mock",
              },
            },
            { status: 201 },
          );
        }
        if (url === "/api/v1/devices/enrollments/denr_claimed_1/approve" && method === "POST") {
          overviewState = {
            ...overviewState,
            enrollments: [],
          };
          return Response.json({ ok: true });
        }
        if (url === "/api/v1/devices/dev_active_1/grants" && method === "PUT") {
          overviewState = {
            ...overviewState,
            devices: overviewState.devices.map((d) =>
              d.deviceId === "dev_active_1"
                ? {
                    ...d,
                    scopes: body.scopes,
                    grantRevision: d.grantRevision + 1,
                    ...(body.resources ? { resources: body.resources } : {}),
                  }
                : d,
            ),
          };
          return Response.json({ ok: true, deviceId: "dev_active_1", scopes: body.scopes });
        }
        if (url === "/api/v1/devices/dev_active_1/revoke" && method === "POST") {
          overviewState = {
            ...overviewState,
            devices: overviewState.devices.map((d) =>
              d.deviceId === "dev_active_1" ? { ...d, status: "revoked" } : d,
            ),
          };
          return Response.json({ ok: true, deviceId: "dev_active_1", status: "revoked" });
        }
        throw new Error(`Unexpected request: ${method} ${url}`);
      }),
    );

    const Wrapper = makeWrapper();
    render(
      <Wrapper>
        <DevicesRemoteAccessSection />
      </Wrapper>,
    );

    // Peer-link invariant note and registered device appear once overview finishes loading.
    expect(await screen.findByText("Work Browser")).toBeInTheDocument();
    expect(
      screen.getByText("Node-to-node peer links stay connected when Remote Access is OFF"),
    ).toBeInTheDocument();
    expect(screen.getByText("New Phone")).toBeInTheDocument();
    expect(screen.getByText("512-890")).toBeInTheDocument();

    // Toggling Remote Access OFF shows immediate disconnect warning and saves PUT.
    const raCheckbox = screen.getByLabelText("Allow remote owner devices to sign in to this node");
    fireEvent.click(raCheckbox);
    expect(
      screen.getByText("Switching Remote Access OFF immediately disconnects all remote device sessions."),
    ).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Save Remote Access" }));
    await waitFor(() =>
      expect(
        calls.some(
          (c) =>
            c.url === "/api/v1/admin/settings/remote-access" &&
            c.method === "PUT" &&
            (c.body as { enabled: boolean }).enabled === false,
        ),
      ).toBe(true),
    );

    // Approve pending enrollment.
    fireEvent.click(screen.getByRole("button", { name: "Approve (Read-only)" }));
    await waitFor(() =>
      expect(
        calls.some(
          (c) =>
            c.url === "/api/v1/devices/enrollments/denr_claimed_1/approve" &&
            c.method === "POST",
        ),
      ).toBe(true),
    );

    // Toggle Message scope on Work Browser.
    fireEvent.click(screen.getByLabelText("Work Browser Message scope"));
    await waitFor(() =>
      expect(
        calls.some(
          (c) =>
            c.url === "/api/v1/devices/dev_active_1/grants" &&
            c.method === "PUT" &&
            JSON.stringify((c.body as { scopes: string[] }).scopes) ===
              JSON.stringify(["read", "message"]),
        ),
      ).toBe(true),
    );

    // Edit Allowed Agent IDs, Allowed Thread IDs, and Stop operate action, then Save grants.
    fireEvent.change(screen.getByLabelText("Work Browser allowed agent IDs"), {
      target: { value: "a_triage, a_vector" },
    });
    fireEvent.change(screen.getByLabelText("Work Browser allowed thread IDs"), {
      target: { value: "t_design" },
    });
    fireEvent.click(screen.getByLabelText("Work Browser Stop operate action"));
    fireEvent.click(screen.getByLabelText("Save resources for Work Browser"));
    await waitFor(() =>
      expect(
        calls.some(
          (c) =>
            c.url === "/api/v1/devices/dev_active_1/grants" &&
            c.method === "PUT" &&
            JSON.stringify((c.body as { resources?: unknown }).resources) ===
              JSON.stringify({
                agentIds: ["a_triage", "a_vector"],
                threadIds: ["t_design"],
                projectIds: [],
                operateActions: ["stop"],
                denyAgentIds: [],
                denyThreadIds: [],
              }),
        ),
      ).toBe(true),
    );

    // Open Pair a device modal and check QR SVG, pairing code, confirmation code, and expiry timer.
    fireEvent.click(screen.getByRole("button", { name: "Pair a device" }));
    expect(await screen.findByTestId("issued-pairing-code")).toHaveTextContent(
      "nx_pair_modal_secret",
    );
    expect(screen.getByTestId("issued-confirmation-code")).toHaveTextContent("304-991");
    expect(screen.getByTestId("pairing-qr-svg").innerHTML).toContain("<svg");
    expect(screen.getByTestId("issued-expiry-timer")).toHaveTextContent(/\dm \d\ds/);

    // Close modal and revoke device.
    fireEvent.click(screen.getByRole("button", { name: "Close" }));
    fireEvent.click(screen.getByRole("button", { name: "Revoke Work Browser" }));
    await waitFor(() =>
      expect(
        calls.some(
          (c) => c.url === "/api/v1/devices/dev_active_1/revoke" && c.method === "POST",
        ),
      ).toBe(true),
    );
  });

  it("wires requireSignupBeforePairing and firstPasskeyDefault + hides Approve as Owner for ed25519 enrollments", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = String(input);
        if (url === "/api/v1/whoami") {
          return Response.json({
            name: "owner",
            sessionId: "local-operator",
            kind: "human",
            tier: "admin",
            presence: "online",
          });
        }
        if (url === "/api/v1/devices") {
          return Response.json({
            nodeId: "node-local-2",
            keyEpoch: 1,
            signingFingerprint: "abcd".repeat(16),
            publicKeySpkiB64: "MCowBQYDK2VwAyEAtest",
            ownerEnrolled: false,
            ownerName: null,
            firstPasskeyDefault: "owner",
            requireSignupBeforePairing: true,
            remoteAccess: {
              enabled: true,
              carrierMode: "direct",
              publicUrl: null,
              relayUrl: null,
              policyRevision: 1,
              updatedAt: 1_700_000_000_000,
            },
            devices: [],
            enrollments: [
              {
                enrollmentId: "denr_ed",
                confirmationCode: "111-222",
                label: "Ed25519 CLI",
                deviceKind: "desktop",
                authKind: "ed25519",
                publicKeyFingerprint: "11".repeat(32),
                credentialId: null,
                status: "claimed",
                expiresAt: Date.now() + 120_000,
                createdAt: 1_700_000_000_000,
                claimedAt: 1_700_000_010_000,
                resolvedAt: null,
                approvedDeviceId: null,
              },
              {
                enrollmentId: "denr_webauthn",
                confirmationCode: "333-444",
                label: "Passkey Browser",
                deviceKind: "browser",
                authKind: "webauthn_es256",
                publicKeyFingerprint: "22".repeat(32),
                credentialId: "cred_pk_1",
                status: "claimed",
                expiresAt: Date.now() + 120_000,
                createdAt: 1_700_000_000_000,
                claimedAt: 1_700_000_010_000,
                resolvedAt: null,
                approvedDeviceId: null,
              },
            ],
          } satisfies DevicesOverviewDto);
        }
        throw new Error(`Unexpected URL ${url}`);
      }),
    );

    const Wrapper = makeWrapper();
    render(
      <Wrapper>
        <DevicesRemoteAccessSection />
      </Wrapper>,
    );

    expect(
      await screen.findByText(/Create an owner passkey before pairing additional devices/i),
    ).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Pair a device" })).toBeDisabled();
    // Only 1 "Approve as Owner" button (for WebAuthn Passkey Browser, NOT for ed25519 CLI).
    expect(screen.getAllByRole("button", { name: "Approve as Owner" })).toHaveLength(1);
    expect(screen.getAllByRole("button", { name: "Approve (Read-only)" })).toHaveLength(2);
  });
});
