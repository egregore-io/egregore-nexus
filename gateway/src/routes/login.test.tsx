// TDD for the /login page (Local Login + Owner Device pairing & sign-in).
import { generateKeyPairSync, sign as nodeSign } from "node:crypto";
import { afterEach, describe, expect, it, vi } from "vitest";
import { render, screen, fireEvent, waitFor } from "@testing-library/react";

import {
  clearSavedOwnerDevice,
  loadSavedOwnerDevice,
  saveOwnerDevice,
} from "@app/deviceAuth";
import { sha256Buffer } from "@server/devices/crypto";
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
});
