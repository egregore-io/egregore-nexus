// TDD for the /login page (Local Login + Owner Device pairing & sign-in).
import { afterEach, describe, expect, it, vi } from "vitest";
import { render, screen, fireEvent, waitFor } from "@testing-library/react";

import {
  clearSavedOwnerDevice,
  indexedDbDeviceKeyStore,
  loadSavedOwnerDevice,
  saveOwnerDevice,
} from "@app/deviceAuth";
import { LoginPage } from "./login";

type FetchMock = ReturnType<typeof vi.fn>;

function mockFetch(status: number, body: unknown): FetchMock {
  return vi.fn(async () =>
    new Response(JSON.stringify(body), { status }),
  );
}

describe("LoginPage component", () => {
  afterEach(() => {
    clearSavedOwnerDevice();
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
  });

  it("renders a name input and a submit button", () => {
    render(<LoginPage onSuccess={() => void 0} />);
    expect(screen.getByRole("textbox", { name: /name/i })).toBeInTheDocument();
    expect(screen.getByLabelText(/password/i)).toBeInTheDocument();
    expect(screen.getByRole("button", { name: /enter/i })).toBeInTheDocument();
  });

  it("submits POST /api/login with the entered name and calls onSuccess", async () => {
    const fetchMock = mockFetch(200, { ok: true });
    vi.stubGlobal("fetch", fetchMock);

    const onSuccess = vi.fn();
    render(<LoginPage onSuccess={onSuccess} />);

    fireEvent.change(screen.getByRole("textbox", { name: /name/i }), {
      target: { value: "alice" },
    });
    fireEvent.change(screen.getByLabelText(/password/i), {
      target: { value: "pw" },
    });
    fireEvent.click(screen.getByRole("button", { name: /enter/i }));

    await waitFor(() => expect(onSuccess).toHaveBeenCalledOnce());

    expect(fetchMock).toHaveBeenCalledWith(
      "/api/login",
      expect.objectContaining({
        method: "POST",
        body: JSON.stringify({ name: "alice", password: "pw" }),
      }),
    );
  });

  it("shows an error message when the server returns non-ok", async () => {
    vi.stubGlobal("fetch", mockFetch(400, { error: "name is required" }));

    render(<LoginPage onSuccess={() => void 0} />);

    fireEvent.change(screen.getByRole("textbox", { name: /name/i }), {
      target: { value: "bad-name" },
    });
    fireEvent.change(screen.getByLabelText(/password/i), {
      target: { value: "pw" },
    });
    fireEvent.click(screen.getByRole("button", { name: /enter/i }));

    await waitFor(() =>
      expect(screen.getByRole("alert")).toBeInTheDocument(),
    );
  });

  it("does not submit when name field is empty", () => {
    const fetchMock = vi.fn();
    vi.stubGlobal("fetch", fetchMock);

    render(<LoginPage onSuccess={() => void 0} />);
    fireEvent.click(screen.getByRole("button", { name: /enter/i }));

    expect(fetchMock).not.toHaveBeenCalledWith(
      "/api/login",
      expect.objectContaining({ method: "POST" }),
    );
  });

  it("does not submit when password field is empty", () => {
    const fetchMock = vi.fn();
    vi.stubGlobal("fetch", fetchMock);

    render(<LoginPage onSuccess={() => void 0} />);
    fireEvent.change(screen.getByRole("textbox", { name: /name/i }), {
      target: { value: "alice" },
    });
    fireEvent.click(screen.getByRole("button", { name: /enter/i }));

    expect(fetchMock).not.toHaveBeenCalledWith(
      "/api/login",
      expect.objectContaining({ method: "POST" }),
    );
  });

  it("switches to Owner Device tab automatically when GET /api/login reports directLoopback=false and shows reason banners", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async () =>
        Response.json({ error: "not logged in", directLoopback: false }, { status: 401 }),
      ),
    );

    render(<LoginPage onSuccess={() => void 0} initialReason="remote_access_disabled" />);
    expect(screen.getByRole("status")).toHaveTextContent(
      "Remote access is disabled on this host.",
    );
    await waitFor(() => {
      expect(screen.getByRole("tab", { name: "Owner Device" })).toHaveAttribute(
        "aria-selected",
        "true",
      );
    });
  });

  it("supports 1-click sign-in and forgetting a saved owner device", async () => {
    const keys = new Map<string, CryptoKeyPair>();
    const pair = (await crypto.subtle.generateKey(
      { name: "Ed25519" },
      false,
      ["sign", "verify"],
    )) as CryptoKeyPair;
    keys.set("local_k1", pair);
    vi.spyOn(indexedDbDeviceKeyStore, "get").mockImplementation(async (id) => keys.get(id) ?? null);
    vi.spyOn(indexedDbDeviceKeyStore, "delete").mockImplementation(async (id) => {
      keys.delete(id);
    });

    saveOwnerDevice({
      deviceId: "dev_saved_1",
      label: "Earl Browser",
      deviceKind: "browser",
      authKind: "ed25519",
      nodeId: "node-1",
      keyEpoch: 1,
      publicKeyFingerprint: "ab".repeat(32),
      localKeyId: "local_k1",
    });

    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = String(input);
        if (url === "/api/login") {
          return Response.json(
            { error: "device session revoked or expired", code: "device_revoked", directLoopback: false },
            { status: 401 },
          );
        }
        if (url === "/api/v1/device-auth/challenge") {
          return Response.json({
            challengeId: "dchg_saved",
            challengeB64: "abc",
            deviceId: "dev_saved_1",
            nodeId: "node-1",
            keyEpoch: 1,
            expiresAt: Date.now() + 60_000,
          });
        }
        if (url === "/api/v1/device-auth/verify") {
          return Response.json({
            sessionId: "dvs_1",
            deviceId: "dev_saved_1",
            keyEpoch: 1,
            policyRevision: 1,
            expiresAt: Date.now() + 3_600_000,
            scopes: ["read"],
          });
        }
        throw new Error(`Unexpected URL ${url}`);
      }),
    );

    const onSuccess = vi.fn();
    render(<LoginPage onSuccess={onSuccess} initialReason="device_revoked" />);

    expect(screen.getByRole("status")).toHaveTextContent(
      "This device session was revoked or expired",
    );
    fireEvent.click(screen.getByRole("button", { name: "Sign in as Earl Browser" }));
    await waitFor(() => expect(onSuccess).toHaveBeenCalledOnce());

    fireEvent.click(screen.getByRole("button", { name: "Forget saved device" }));
    await waitFor(() => expect(loadSavedOwnerDevice()).toBeNull());
    expect(screen.getByRole("button", { name: "Pair this browser" })).toBeInTheDocument();
  });

  it("pairs a browser, displays the confirmation code, polls status, and signs in on approval", async () => {
    const keys = new Map<string, CryptoKeyPair>();
    vi.spyOn(indexedDbDeviceKeyStore, "put").mockImplementation(async (id, pair) => {
      keys.set(id, pair);
    });
    vi.spyOn(indexedDbDeviceKeyStore, "get").mockImplementation(async (id) => keys.get(id) ?? null);
    vi.spyOn(indexedDbDeviceKeyStore, "delete").mockImplementation(async (id) => {
      keys.delete(id);
    });

    let statusPolls = 0;
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = String(input);
        if (url === "/api/login") {
          return Response.json({ error: "not logged in", directLoopback: false }, { status: 401 });
        }
        if (url === "/api/v1/device-auth/info") {
          return Response.json({ nodeId: "node-pair", keyEpoch: 1, remoteAccessEnabled: true });
        }
        if (url === "/api/v1/device-auth/enroll/claim") {
          return Response.json(
            {
              status: "pending_approval",
              enrollmentId: "denr_pair_1",
              confirmationCode: "731-904",
              expiresAt: Date.now() + 60_000,
            },
            { status: 202 },
          );
        }
        if (url === "/api/v1/device-auth/enroll/status") {
          statusPolls += 1;
          if (statusPolls === 1) {
            return Response.json({
              status: "pending_approval",
              enrollmentId: "denr_pair_1",
              expiresAt: Date.now() + 60_000,
            });
          }
          return Response.json({
            status: "approved",
            enrollmentId: "denr_pair_1",
            expiresAt: Date.now() + 60_000,
            deviceId: "dev_newly_paired",
            keyEpoch: 1,
            nodeId: "node-pair",
          });
        }
        if (url === "/api/v1/device-auth/challenge") {
          return Response.json({
            challengeId: "dchg_new",
            challengeB64: "chg_b64",
            deviceId: "dev_newly_paired",
            nodeId: "node-pair",
            keyEpoch: 1,
            expiresAt: Date.now() + 60_000,
          });
        }
        if (url === "/api/v1/device-auth/verify") {
          return Response.json({
            sessionId: "dvs_new",
            deviceId: "dev_newly_paired",
            keyEpoch: 1,
            policyRevision: 1,
            expiresAt: Date.now() + 3_600_000,
            scopes: ["read"],
          });
        }
        throw new Error(`Unexpected URL ${url}`);
      }),
    );

    const onSuccess = vi.fn();
    render(
      <LoginPage
        onSuccess={onSuccess}
        initialTab="device"
        initialPair="nx_pair_fresh_1"
        pollIntervalMs={10}
      />,
    );

    fireEvent.change(screen.getByLabelText("Device label"), {
      target: { value: "Tablet Chrome" },
    });
    fireEvent.click(screen.getByRole("button", { name: "Pair this browser" }));

    expect(await screen.findByTestId("device-confirmation-code")).toHaveTextContent("731-904");
    await waitFor(() => expect(onSuccess).toHaveBeenCalledOnce());
    expect(loadSavedOwnerDevice()?.deviceId).toBe("dev_newly_paired");
  });
});
