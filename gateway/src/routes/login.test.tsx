// TDD for the /login page (Local Login + Owner Device pairing & sign-in).
import { generateKeyPairSync, sign as nodeSign } from "node:crypto";
import { afterEach, describe, expect, it, vi } from "vitest";
import { act, render, screen, fireEvent, waitFor } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";

const mockNavigate = vi.fn();
vi.mock("@tanstack/react-router", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@tanstack/react-router")>();
  return {
    ...actual,
    useNavigate: () => mockNavigate,
  };
});

import {
  clearSavedOwnerDevice,
  loadSavedOwnerDevice,
  notifyAuthRevoked,
  saveOwnerDevice,
} from "@app/deviceAuth";
import { sha256Buffer } from "@server/devices/crypto";
import { AuthGate } from "./__root";
import { LoginPage } from "./login";

function installWebAuthnBrowserMock() {
  const { publicKey, privateKey } = generateKeyPairSync("ec", { namedCurve: "prime256v1" });
  const spkiDer = publicKey.export({ format: "der", type: "spki" }) as Buffer;
  const rawId = Buffer.from("login_cred_1", "utf8");

  Object.defineProperty(window, "isSecureContext", { configurable: true, value: true });
  vi.stubGlobal("PublicKeyCredential", function PublicKeyCredential() {});
  Object.defineProperty(navigator, "credentials", {
    configurable: true,
    value: {
      create: vi.fn(async () => ({
        rawId: rawId.buffer.slice(rawId.byteOffset, rawId.byteOffset + rawId.byteLength),
        response: {
          getPublicKey: () =>
            spkiDer.buffer.slice(spkiDer.byteOffset, spkiDer.byteOffset + spkiDer.byteLength),
        },
      })),
      get: vi.fn(async (opts: { publicKey: { challenge: ArrayBuffer } }) => {
        const authData = Buffer.alloc(37);
        sha256Buffer(window.location.hostname || "localhost").copy(authData, 0);
        authData[32] = 0x05;
        authData.writeUInt32BE(1, 33);
        const clientDataJSON = Buffer.from(
          JSON.stringify({
            type: "webauthn.get",
            challenge: Buffer.from(opts.publicKey.challenge).toString("base64url"),
            origin: window.location.origin,
            crossOrigin: false,
          }),
          "utf8",
        );
        const signature = nodeSign("sha256", Buffer.concat([authData, sha256Buffer(clientDataJSON)]), privateKey);
        return {
          rawId: rawId.buffer.slice(rawId.byteOffset, rawId.byteOffset + rawId.byteLength),
          response: {
            authenticatorData: authData.buffer.slice(authData.byteOffset, authData.byteOffset + authData.byteLength),
            clientDataJSON: clientDataJSON.buffer.slice(clientDataJSON.byteOffset, clientDataJSON.byteOffset + clientDataJSON.byteLength),
            signature: signature.buffer.slice(signature.byteOffset, signature.byteOffset + signature.byteLength),
          },
        };
      }),
    },
  });
}

type FetchMock = ReturnType<typeof vi.fn>;

function mockFetch(status: number, body: unknown): FetchMock {
  return vi.fn(async () =>
    new Response(JSON.stringify(body), { status }),
  );
}

describe("LoginPage component", () => {
  afterEach(() => {
    vi.useRealTimers();
    mockNavigate.mockReset();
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

  it("supports 1-click passkey sign-in, forgets a saved device, and shows no WebAuthn toggle", async () => {
    installWebAuthnBrowserMock();

    saveOwnerDevice({
      deviceId: "dev_saved_1",
      label: "Earl Browser",
      deviceKind: "browser",
      authKind: "webauthn_es256",
      nodeId: "node-1",
      keyEpoch: 1,
      publicKeyFingerprint: "ab".repeat(32),
      credentialId: Buffer.from("login_cred_1", "utf8").toString("base64url"),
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
            challengeB64: Buffer.from("abc-challenge-bytes").toString("base64url"),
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
    expect(screen.queryByLabelText(/Use passkey/i)).not.toBeInTheDocument();
  });

  it("fails closed with clear message on unsupported non-HTTPS browser without downgrade", () => {
    Object.defineProperty(window, "isSecureContext", { configurable: true, value: false });
    render(<LoginPage onSuccess={() => void 0} initialTab="device" initialPair="nx_pair_1" />);
    expect(screen.getByRole("alert")).toHaveTextContent(/Software key fallback is disabled/i);
    expect(screen.getByRole("button", { name: "Pair this browser" })).toBeDisabled();
  });

  it("pairs a browser via mandatory WebAuthn, displays the confirmation code, polls status, and signs in on approval", async () => {
    installWebAuthnBrowserMock();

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

  it("U1: AuthGate redirects remote 401 (directLoopback=false) to /login Owner Device tab and clears QueryClient on auth revocation", async () => {
    const qc = new QueryClient();
    qc.setQueryData(["privileged", "test"], { secret: "data" });
    const cancelSpy = vi.spyOn(qc, "cancelQueries");
    const clearSpy = vi.spyOn(qc, "clear");

    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = String(input);
        if (url === "/api/login") {
          return Response.json({ error: "not logged in", directLoopback: false }, { status: 401 });
        }
        throw new Error(`Unexpected URL ${url}`);
      }),
    );

    const { unmount } = render(
      <QueryClientProvider client={qc}>
        <AuthGate />
      </QueryClientProvider>,
    );

    await waitFor(() =>
      expect(mockNavigate).toHaveBeenCalledWith({
        to: "/login",
        search: { mode: "device" },
      }),
    );

    // Explicit auth revocation clears QueryClient cache so Back never flashes cached privileged data.
    act(() => {
      notifyAuthRevoked("device_revoked");
    });
    expect(cancelSpy).toHaveBeenCalled();
    expect(clearSpy).toHaveBeenCalled();
    expect(qc.getQueryData(["privileged", "test"])).toBeUndefined();
    expect(mockNavigate).toHaveBeenLastCalledWith({
      to: "/login",
      search: { reason: "device_revoked" },
    });

    unmount();

    // Navigating to /login renders Owner Device tab directly when directLoopback=false.
    render(<LoginPage onSuccess={() => void 0} />);
    await waitFor(() => {
      expect(screen.getByRole("tab", { name: "Owner Device" })).toHaveAttribute(
        "aria-selected",
        "true",
      );
    });
  });

  it("U2: single-flight approval polling executes exact 1 challenge/verify & 1 transition even when signInRegisteredDevice spans multiple 1.5s poll intervals", async () => {
    installWebAuthnBrowserMock();
    vi.useFakeTimers({ toFake: ["setInterval", "clearInterval"] });

    let statusPolls = 0;
    let challengeCalls = 0;
    let verifyCalls = 0;
    let releaseVerify!: () => void;
    const verifyGate = new Promise<void>((resolve) => {
      releaseVerify = resolve;
    });

    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = String(input);
        if (url === "/api/login") {
          return Response.json({ error: "not logged in", directLoopback: false }, { status: 401 });
        }
        if (url === "/api/v1/device-auth/info") {
          return Response.json({ nodeId: "node-u2", keyEpoch: 1, remoteAccessEnabled: true });
        }
        if (url === "/api/v1/device-auth/enroll/claim") {
          return Response.json(
            {
              status: "pending_approval",
              enrollmentId: "denr_u2_1",
              confirmationCode: "888-222",
              expiresAt: Date.now() + 60_000,
            },
            { status: 202 },
          );
        }
        if (url === "/api/v1/device-auth/enroll/status") {
          statusPolls += 1;
          return Response.json({
            status: "approved",
            enrollmentId: "denr_u2_1",
            expiresAt: Date.now() + 60_000,
            deviceId: "dev_u2_1",
            keyEpoch: 1,
            nodeId: "node-u2",
          });
        }
        if (url === "/api/v1/device-auth/challenge") {
          challengeCalls += 1;
          return Response.json({
            challengeId: "dchg_u2",
            challengeB64: "chg_u2_b64",
            deviceId: "dev_u2_1",
            nodeId: "node-u2",
            keyEpoch: 1,
            expiresAt: Date.now() + 60_000,
          });
        }
        if (url === "/api/v1/device-auth/verify") {
          verifyCalls += 1;
          await verifyGate;
          return Response.json({
            sessionId: "dvs_u2",
            deviceId: "dev_u2_1",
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
        initialPair="nx_pair_u2"
        pollIntervalMs={1500}
      />,
    );

    const advanceInterval = async (ms: number) => {
      await act(async () => {
        await vi.advanceTimersByTimeAsync(ms);
      });
    };

    fireEvent.click(screen.getByRole("button", { name: "Pair this browser" }));
    expect(await screen.findByTestId("device-confirmation-code")).toHaveTextContent("888-222");

    // First 1.5s interval -> approved -> enters signInRegisteredDevice and holds on verifyGate.
    await advanceInterval(1500);
    await waitFor(() => expect(verifyCalls).toBe(1));
    expect(statusPolls).toBe(1);
    expect(challengeCalls).toBe(1);
    expect(onSuccess).not.toHaveBeenCalled();

    // Advance 6+ seconds (4+ extra 1.5s intervals) while verifyGate is STILL held -> ZERO extra polls/challenges/verifies!
    await advanceInterval(6500);
    expect(statusPolls).toBe(1);
    expect(challengeCalls).toBe(1);
    expect(verifyCalls).toBe(1);
    expect(onSuccess).not.toHaveBeenCalled();

    // Resolve verifyGate -> exact 1 transition!
    releaseVerify();
    await waitFor(() => expect(onSuccess).toHaveBeenCalledTimes(1));
  });

  it("U2: refusal and expiry stop polling cleanly, and cancel or unmount while signInRegisteredDevice is held fires zero stale transitions", async () => {
    installWebAuthnBrowserMock();
    vi.useFakeTimers({ toFake: ["setInterval", "clearInterval"] });

    const advanceInterval = async (ms: number) => {
      await act(async () => {
        await vi.advanceTimersByTimeAsync(ms);
      });
    };

    let mode: "refused" | "expired" | "approved" = "refused";
    let statusPolls = 0;
    let verifyCalls = 0;
    let releaseVerify!: () => void;
    let verifyGate = new Promise<void>((resolve) => {
      releaseVerify = resolve;
    });

    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = String(input);
        if (url === "/api/login") {
          return Response.json({ error: "not logged in", directLoopback: false }, { status: 401 });
        }
        if (url === "/api/v1/device-auth/info") {
          return Response.json({ nodeId: "node-u2b", keyEpoch: 1, remoteAccessEnabled: true });
        }
        if (url === "/api/v1/device-auth/enroll/claim") {
          return Response.json(
            {
              status: "pending_approval",
              enrollmentId: "denr_u2_2",
              confirmationCode: "111-333",
              expiresAt: Date.now() + 60_000,
            },
            { status: 202 },
          );
        }
        if (url === "/api/v1/device-auth/enroll/status") {
          statusPolls += 1;
          if (mode === "refused" || mode === "expired") {
            return Response.json({
              status: mode,
              enrollmentId: "denr_u2_2",
              expiresAt: Date.now() + 60_000,
            });
          }
          return Response.json({
            status: "approved",
            enrollmentId: "denr_u2_2",
            expiresAt: Date.now() + 60_000,
            deviceId: "dev_u2_2",
            keyEpoch: 1,
            nodeId: "node-u2b",
          });
        }
        if (url === "/api/v1/device-auth/challenge") {
          return Response.json({
            challengeId: "dchg_u2b",
            challengeB64: "chg_u2b_b64",
            deviceId: "dev_u2_2",
            nodeId: "node-u2b",
            keyEpoch: 1,
            expiresAt: Date.now() + 60_000,
          });
        }
        if (url === "/api/v1/device-auth/verify") {
          verifyCalls += 1;
          await verifyGate;
          return Response.json({
            sessionId: "dvs_u2b",
            deviceId: "dev_u2_2",
            keyEpoch: 1,
            policyRevision: 1,
            expiresAt: Date.now() + 3_600_000,
            scopes: ["read"],
          });
        }
        throw new Error(`Unexpected URL ${url}`);
      }),
    );

    // 1. Refusal stops polling.
    const onSuccessRefused = vi.fn();
    const view1 = render(
      <LoginPage
        onSuccess={onSuccessRefused}
        initialTab="device"
        initialPair="nx_pair_refuse"
        pollIntervalMs={1500}
      />,
    );
    fireEvent.click(screen.getByRole("button", { name: "Pair this browser" }));
    await screen.findByTestId("device-confirmation-code");
    await advanceInterval(1500);
    expect(await screen.findByText(/Pairing request was refused on the host/i)).toBeInTheDocument();
    const pollsAfterRefuse = statusPolls;
    await advanceInterval(5000);
    expect(statusPolls).toBe(pollsAfterRefuse);
    expect(onSuccessRefused).not.toHaveBeenCalled();
    view1.unmount();

    // 2. Expiry stops polling.
    mode = "expired";
    statusPolls = 0;
    const view2 = render(
      <LoginPage
        onSuccess={() => void 0}
        initialTab="device"
        initialPair="nx_pair_expire"
        pollIntervalMs={1500}
      />,
    );
    fireEvent.click(screen.getByRole("button", { name: "Pair this browser" }));
    await screen.findByTestId("device-confirmation-code");
    await advanceInterval(1500);
    expect(await screen.findByText(/Pairing code expired before approval/i)).toBeInTheDocument();
    const pollsAfterExpire = statusPolls;
    await advanceInterval(5000);
    expect(statusPolls).toBe(pollsAfterExpire);
    view2.unmount();

    // 3. Cancel pairing while signInRegisteredDevice is held -> resolves with ZERO stale navigation!
    mode = "approved";
    verifyCalls = 0;
    const onSuccessCancel = vi.fn();
    const view3 = render(
      <LoginPage
        onSuccess={onSuccessCancel}
        initialTab="device"
        initialPair="nx_pair_cancel"
        pollIntervalMs={1500}
      />,
    );
    fireEvent.click(screen.getByRole("button", { name: "Pair this browser" }));
    await screen.findByTestId("device-confirmation-code");
    await advanceInterval(1500);
    await waitFor(() => expect(verifyCalls).toBe(1));
    fireEvent.click(screen.getByRole("button", { name: "Cancel pairing" }));
    releaseVerify();
    await act(async () => {
      await Promise.resolve();
    });
    expect(onSuccessCancel).not.toHaveBeenCalled();
    view3.unmount();

    // 4. Unmount while signInRegisteredDevice is held -> resolves with ZERO stale navigation!
    verifyGate = new Promise<void>((resolve) => {
      releaseVerify = resolve;
    });
    const onSuccessUnmount = vi.fn();
    const view4 = render(
      <LoginPage
        onSuccess={onSuccessUnmount}
        initialTab="device"
        initialPair="nx_pair_unmount"
        pollIntervalMs={1500}
      />,
    );
    fireEvent.click(screen.getByRole("button", { name: "Pair this browser" }));
    await screen.findByTestId("device-confirmation-code");
    await advanceInterval(1500);
    await waitFor(() => expect(verifyCalls).toBe(2));
    view4.unmount();
    releaseVerify();
    await act(async () => {
      await Promise.resolve();
    });
    expect(onSuccessUnmount).not.toHaveBeenCalled();
  });

  it("T-1164: surfaces clear inline alerts for expired pairing code, non-JSON 502 relay errors, cancelled/SecurityError WebAuthn, polling failures (without looping forever), and revoked sign-in", async () => {
    installWebAuthnBrowserMock();

    // 1. Expired pairing code from server -> clear inline alert.
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = String(input);
        if (url === "/api/login") {
          return Response.json({ error: "not logged in", directLoopback: false }, { status: 401 });
        }
        if (url === "/api/v1/device-auth/info") {
          return Response.json({ nodeId: "node-err", keyEpoch: 1, remoteAccessEnabled: true });
        }
        if (url === "/api/v1/device-auth/enroll/claim") {
          return Response.json(
            { error: { code: "pairing_code_expired", message: "pairing code has expired" } },
            { status: 410 },
          );
        }
        throw new Error(`Unexpected URL ${url}`);
      }),
    );

    const view1 = render(
      <LoginPage onSuccess={() => void 0} initialTab="device" initialPair="nx_pair_expired_1" />,
    );
    fireEvent.click(screen.getByRole("button", { name: "Pair this browser" }));
    expect(await screen.findByRole("alert")).toHaveTextContent(/pairing code has expired/i);
    view1.unmount();

    // 2. Non-JSON 502 error from proxy/relay -> clear inline alert.
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = String(input);
        if (url === "/api/login") {
          return Response.json({ error: "not logged in", directLoopback: false }, { status: 401 });
        }
        if (url === "/api/v1/device-auth/info") {
          return new Response("<html>502 Bad Gateway</html>", { status: 502 });
        }
        throw new Error(`Unexpected URL ${url}`);
      }),
    );
    const view2 = render(
      <LoginPage onSuccess={() => void 0} initialTab="device" initialPair="nx_pair_502" />,
    );
    fireEvent.click(screen.getByRole("button", { name: "Pair this browser" }));
    expect(await screen.findByRole("alert")).toHaveTextContent(/Gateway or relay tunnel is unreachable \(HTTP 502\)/i);
    view2.unmount();

    // 3. Cancelled WebAuthn prompt & SecurityError -> clear inline alert.
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = String(input);
        if (url === "/api/login") {
          return Response.json({ error: "not logged in", directLoopback: false }, { status: 401 });
        }
        if (url === "/api/v1/device-auth/info") {
          return Response.json({ nodeId: "node-err", keyEpoch: 1, remoteAccessEnabled: true });
        }
        throw new Error(`Unexpected URL ${url}`);
      }),
    );
    Object.defineProperty(navigator, "credentials", {
      configurable: true,
      value: {
        create: vi.fn(async () => {
          const err = new Error("The operation either timed out or was not allowed.");
          err.name = "NotAllowedError";
          throw err;
        }),
        get: vi.fn(),
      },
    });
    const view3 = render(
      <LoginPage onSuccess={() => void 0} initialTab="device" initialPair="nx_pair_cancel_1" />,
    );
    fireEvent.click(screen.getByRole("button", { name: "Pair this browser" }));
    expect(await screen.findByRole("alert")).toHaveTextContent(/Passkey prompt was cancelled or timed out/i);
    view3.unmount();

    Object.defineProperty(navigator, "credentials", {
      configurable: true,
      value: {
        create: vi.fn(async () => {
          const err = new Error("SecurityError");
          err.name = "SecurityError";
          throw err;
        }),
        get: vi.fn(),
      },
    });
    const view3b = render(
      <LoginPage onSuccess={() => void 0} initialTab="device" initialPair="nx_pair_sec_1" />,
    );
    fireEvent.click(screen.getByRole("button", { name: "Pair this browser" }));
    expect(await screen.findByRole("alert")).toHaveTextContent(/HTTPS/i);
    view3b.unmount();

    // 4. Polling enroll/status terminal failure (403 remote_access_disabled) stops polling and shows alert.
    installWebAuthnBrowserMock();
    vi.useFakeTimers({ toFake: ["setInterval", "clearInterval"] });
    let pollCount = 0;
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = String(input);
        if (url === "/api/login") {
          return Response.json({ error: "not logged in", directLoopback: false }, { status: 401 });
        }
        if (url === "/api/v1/device-auth/info") {
          return Response.json({ nodeId: "node-poll", keyEpoch: 1, remoteAccessEnabled: true });
        }
        if (url === "/api/v1/device-auth/enroll/claim") {
          return Response.json(
            {
              status: "pending_approval",
              enrollmentId: "denr_poll_err",
              confirmationCode: "222-444",
              expiresAt: Date.now() + 60_000,
            },
            { status: 202 },
          );
        }
        if (url === "/api/v1/device-auth/enroll/status") {
          pollCount += 1;
          return Response.json(
            { error: { code: "remote_access_disabled", message: "remote access is disabled on this node" } },
            { status: 403 },
          );
        }
        throw new Error(`Unexpected URL ${url}`);
      }),
    );
    const view4 = render(
      <LoginPage
        onSuccess={() => void 0}
        initialTab="device"
        initialPair="nx_pair_poll_403"
        pollIntervalMs={1000}
      />,
    );
    fireEvent.click(screen.getByRole("button", { name: "Pair this browser" }));
    await screen.findByTestId("device-confirmation-code");
    await act(async () => {
      await vi.advanceTimersByTimeAsync(1000);
    });
    expect(await screen.findByRole("alert")).toHaveTextContent(/Remote access is disabled/i);
    const countAfterTerminal = pollCount;
    await act(async () => {
      await vi.advanceTimersByTimeAsync(5000);
    });
    expect(pollCount).toBe(countAfterTerminal);
    view4.unmount();
    vi.useRealTimers();

    // 5. Saved device sign-in failure (403 device_not_active) surfaces clear alert.
    saveOwnerDevice({
      deviceId: "dev_revoked_1",
      label: "Earl iPhone",
      deviceKind: "phone",
      authKind: "webauthn_es256",
      nodeId: "node-sync",
      keyEpoch: 1,
      publicKeyFingerprint: "dd".repeat(32),
      credentialId: Buffer.from("login_cred_1", "utf8").toString("base64url"),
    });
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = String(input);
        if (url === "/api/login") {
          return Response.json({ error: "not logged in", directLoopback: false }, { status: 401 });
        }
        if (url === "/api/v1/device-auth/challenge") {
          return Response.json(
            { error: { code: "device_not_active", message: "device is not active" } },
            { status: 403 },
          );
        }
        throw new Error(`Unexpected URL ${url}`);
      }),
    );
    const view5 = render(<LoginPage onSuccess={() => void 0} initialTab="device" />);
    fireEvent.click(screen.getByRole("button", { name: "Sign in as Earl iPhone" }));
    expect(await screen.findByRole("alert")).toHaveTextContent(/revoked or is no longer active/i);
    view5.unmount();
  });

  it("r2 Decision (a) + P2: renders passkey-only UI (no password form), hides Create owner passkey for remote visitors, and supports ?mode=device&pair=<token>&intent=owner", async () => {
    installWebAuthnBrowserMock();

    // 1. Remote visitor (directLoopback=false, ownerEnrolled=false) sees NO password form and NO "Create owner passkey" action.
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = String(input);
        if (url === "/api/login") {
          return Response.json(
            {
              error: "not logged in",
              directLoopback: false,
              ownerEnrolled: false,
              ownerName: null,
              remoteAccessEnabled: true,
            },
            { status: 401 },
          );
        }
        throw new Error(`Unexpected URL ${url}`);
      }),
    );

    const viewRemote = render(<LoginPage onSuccess={() => void 0} />);
    await waitFor(() => {
      expect(screen.getByRole("button", { name: "Pair this browser" })).toBeInTheDocument();
    });
    expect(screen.queryByLabelText(/password/i)).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: /create owner passkey/i })).not.toBeInTheDocument();
    viewRemote.unmount();

    // 2. ?mode=device&pair=<token>&intent=owner shows owner sign-up copy and reuses WebAuthn enrollment flow.
    window.history.replaceState({}, "", "/login?mode=device&pair=nx_pair_owner_intent&intent=owner");
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = String(input);
        if (url === "/api/login") {
          return Response.json(
            {
              error: "not logged in",
              directLoopback: false,
              ownerEnrolled: false,
              ownerName: null,
              remoteAccessEnabled: true,
            },
            { status: 401 },
          );
        }
        if (url === "/api/v1/device-auth/info") {
          return Response.json({ nodeId: "node-owner-intent", keyEpoch: 1, remoteAccessEnabled: true });
        }
        if (url === "/api/v1/device-auth/enroll/claim") {
          return Response.json(
            {
              status: "pending_approval",
              enrollmentId: "denr_owner_intent",
              confirmationCode: "909-101",
              expiresAt: Date.now() + 60_000,
            },
            { status: 202 },
          );
        }
        throw new Error(`Unexpected URL ${url}`);
      }),
    );

    const viewIntent = render(<LoginPage onSuccess={() => void 0} />);
    expect(await screen.findByText(/Claim ownership with a passkey/i)).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: /Create owner passkey/i }));
    expect(await screen.findByTestId("device-confirmation-code")).toHaveTextContent("909-101");
    expect(screen.getByText(/claim ownership/i)).toBeInTheDocument();
    viewIntent.unmount();
    window.history.replaceState({}, "", "/login");
  });
});
