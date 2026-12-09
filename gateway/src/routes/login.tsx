// /login — Owner Device pairing/sign-in and Local Login form.
// Styling uses Nexus Lens design tokens exclusively.
import { useEffect, useRef, useState } from "react";
import { useQueryClient } from "@tanstack/react-query";
import { createFileRoute, useNavigate } from "@tanstack/react-router";

import {
  claimDeviceEnrollment,
  detectBrowserDeviceLabel,
  DeviceApiError,
  forgetSavedOwnerDevice,
  isBrowserWebAuthnSupported,
  loadSavedOwnerDevice,
  pollEnrollmentStatus,
  saveOwnerDevice,
  signInDiscoverableOwner,
  signInRegisteredDevice,
  signUpOwnerPasskey,
  type ClaimEnrollmentResult,
  type SavedOwnerDevice,
} from "@app/deviceAuth";
import { gatewayFetch } from "@app/gatewayClient";
import { qk } from "@shared/queryKeys";
import { cn } from "@shared/ui";

export type LoginTab = "device" | "local";

export interface LoginPageProps {
  /** Called after a successful login or device sign-in. */
  onSuccess: () => void;
  /** Optional overrides for unit testing. */
  initialTab?: LoginTab;
  initialReason?: string;
  initialPair?: string;
  pollIntervalMs?: number;
}

function readSearchParams(): { reason?: string; mode?: string; pair?: string } {
  if (typeof window === "undefined") return {};
  const params = new URLSearchParams(window.location.search);
  return {
    reason: params.get("reason") ?? undefined,
    mode: params.get("mode") ?? undefined,
    pair: params.get("pair") ?? undefined,
  };
}

function reasonBannerText(reason: string | undefined): string | null {
  if (reason === "remote_access_disabled") {
    return "Remote access is disabled on this host.";
  }
  if (reason === "device_revoked") {
    return "This device session was revoked or expired. Sign in again or pair this device.";
  }
  return null;
}

export function LoginPage({
  onSuccess,
  initialTab,
  initialReason,
  initialPair,
  pollIntervalMs = 1500,
}: LoginPageProps) {
  const query = readSearchParams();
  const reason = initialReason ?? query.reason;
  const pairParam = initialPair ?? query.pair ?? "";
  const forceDeviceTab =
    initialTab === "device" ||
    query.mode === "device" ||
    Boolean(pairParam) ||
    reason === "device_revoked" ||
    reason === "remote_access_disabled";

  const [tab, setTab] = useState<LoginTab>(initialTab ?? (forceDeviceTab ? "device" : "local"));
  const userPickedTabRef = useRef(Boolean(initialTab || forceDeviceTab));

  // Local Login state
  const [name, setName] = useState("");
  const [password, setPassword] = useState("");
  const [localError, setLocalError] = useState<string | null>(null);
  const [localPending, setLocalPending] = useState(false);

  // Owner Device state
  const [savedDevice, setSavedDevice] = useState<SavedOwnerDevice | null>(() => loadSavedOwnerDevice());
  const [showPairForm, setShowPairForm] = useState<boolean>(() => !loadSavedOwnerDevice() || Boolean(pairParam));
  const [pairInput, setPairInput] = useState(pairParam);
  const [deviceLabel, setDeviceLabel] = useState(() => detectBrowserDeviceLabel());
  const [devicePending, setDevicePending] = useState(false);
  const [deviceError, setDeviceError] = useState<string | null>(null);
  const [claimed, setClaimed] = useState<ClaimEnrollmentResult | null>(null);
  const [enrollmentOutcome, setEnrollmentOutcome] = useState<"waiting" | "refused" | "expired">("waiting");
  const [ownerEnrolled, setOwnerEnrolled] = useState<boolean | null>(null);
  const [ownerNameMeta, setOwnerNameMeta] = useState<string | null>(null);
  const [webAuthnRpId, setWebAuthnRpId] = useState<string | null>(null);
  const [ownerSignupName, setOwnerSignupName] = useState("");
  const [showOwnerSignup, setShowOwnerSignup] = useState(false);

  const webAuthnAvailable = isBrowserWebAuthnSupported();
  const webAuthnUnavailableMessage =
    typeof window !== "undefined" && window.isSecureContext === false
      ? "WebAuthn passkeys require a secure HTTPS (or localhost) origin. Software key fallback is disabled."
      : "This browser does not support WebAuthn passkeys (PublicKeyCredential is unavailable). Software key fallback is disabled.";
  const banner = reasonBannerText(reason);
  const pollInFlightRef = useRef(false);
  const signInInFlightRef = useRef(false);
  const pairingAttemptRef = useRef(0);
  const onSuccessRef = useRef(onSuccess);
  onSuccessRef.current = onSuccess;

  // Detect directLoopback and owner enrollment from GET /api/login on mount.
  useEffect(() => {
    let active = true;
    void Promise.resolve(gatewayFetch("/api/login", { method: "GET", credentials: "include" }))
      .then(async (res) => {
        if (!res) return;
        const body = (await res.json().catch(() => null)) as {
          directLoopback?: boolean;
          ownerEnrolled?: boolean;
          ownerName?: string | null;
          webAuthnRpId?: string | null;
        } | null;
        if (!active) return;
        if (typeof body?.ownerEnrolled === "boolean") {
          setOwnerEnrolled(body.ownerEnrolled);
        }
        if (body?.ownerName !== undefined) {
          setOwnerNameMeta(body.ownerName ?? null);
        }
        if (body?.webAuthnRpId !== undefined) {
          setWebAuthnRpId(body.webAuthnRpId ?? null);
        }
        if (userPickedTabRef.current) return;
        if (body?.directLoopback === false) {
          setTab("device");
        } else if (body?.directLoopback === true) {
          setTab("local");
        }
      })
      .catch(() => {
        // Ignore probe errors; keep initial tab.
      });
    return () => {
      active = false;
    };
  }, []);

  // Poll enrollment status while waiting for local host approval.
  useEffect(() => {
    if (!claimed || enrollmentOutcome !== "waiting") return;
    const attemptId = pairingAttemptRef.current;
    let cancelled = false;
    let consecutiveFailures = 0;
    let timer: ReturnType<typeof setInterval> | undefined;

    const stopPolling = () => {
      if (timer !== undefined) {
        clearInterval(timer);
        timer = undefined;
      }
    };

    const isStale = () => cancelled || attemptId !== pairingAttemptRef.current;

    const checkStatus = async () => {
      if (isStale() || pollInFlightRef.current || signInInFlightRef.current) return;
      if (Date.now() > claimed.expiresAt) {
        stopPolling();
        setEnrollmentOutcome("expired");
        return;
      }
      pollInFlightRef.current = true;
      try {
        const status = await pollEnrollmentStatus({
          enrollmentId: claimed.enrollmentId,
          publicKeyFingerprint: claimed.publicKeyFingerprint,
        });
        if (isStale() || signInInFlightRef.current) return;
        consecutiveFailures = 0;
        setDeviceError(null);
        if (status.status === "approved" && status.deviceId) {
          stopPolling();
          signInInFlightRef.current = true;
          const deviceMeta: SavedOwnerDevice = {
            deviceId: status.deviceId,
            label: claimed.label,
            deviceKind: claimed.deviceKind,
            authKind: claimed.authKind,
            nodeId: status.nodeId ?? claimed.nodeId,
            keyEpoch: status.keyEpoch ?? claimed.keyEpoch ?? 1,
            publicKeyFingerprint: claimed.publicKeyFingerprint,
            ...(claimed.credentialId ? { credentialId: claimed.credentialId } : {}),
            ...(claimed.localKeyId ? { localKeyId: claimed.localKeyId } : {}),
          };
          saveOwnerDevice(deviceMeta);
          setSavedDevice(deviceMeta);
          setDevicePending(true);
          try {
            await signInRegisteredDevice(deviceMeta.deviceId, { device: deviceMeta });
            if (!isStale()) {
              setClaimed(null);
              onSuccessRef.current();
            }
          } catch (err) {
            if (!isStale()) {
              setClaimed(null);
              setShowPairForm(false);
              setDeviceError(err instanceof Error ? err.message : "Device approved, but sign-in failed.");
            }
          } finally {
            if (attemptId === pairingAttemptRef.current) {
              signInInFlightRef.current = false;
            }
            if (!isStale()) setDevicePending(false);
          }
          return;
        }
        if (status.status === "refused") {
          stopPolling();
          setEnrollmentOutcome("refused");
          return;
        }
        if (status.status === "expired") {
          stopPolling();
          setEnrollmentOutcome("expired");
        }
      } catch (err) {
        if (!isStale()) {
          consecutiveFailures += 1;
          const isTerminal =
            err instanceof DeviceApiError &&
            (err.status === 403 ||
              err.status === 404 ||
              err.status === 410 ||
              err.code === "remote_access_disabled" ||
              err.code === "enrollment_not_found" ||
              err.code === "enrollment_expired");
          if (err instanceof DeviceApiError && err.code === "enrollment_expired") {
            setEnrollmentOutcome("expired");
          }
          if (isTerminal || consecutiveFailures >= 3) {
            stopPolling();
          }
          setDeviceError(err instanceof Error ? err.message : "Failed to check enrollment status.");
        }
      } finally {
        if (attemptId === pairingAttemptRef.current) {
          pollInFlightRef.current = false;
        }
      }
    };

    timer = setInterval(() => {
      void checkStatus();
    }, pollIntervalMs);

    return () => {
      cancelled = true;
      stopPolling();
    };
  }, [claimed, enrollmentOutcome, pollIntervalMs]);

  function selectTab(next: LoginTab) {
    userPickedTabRef.current = true;
    setTab(next);
  }

  async function handleLocalSubmit(e: React.FormEvent) {
    e.preventDefault();
    const trimmed = name.trim();
    if (!trimmed) return;
    if (!password) return;

    setLocalPending(true);
    setLocalError(null);

    try {
      const res = await gatewayFetch("/api/login", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ name: trimmed, password }),
      });

      if (!res.ok) {
        const body = (await res.json().catch(() => ({}))) as { error?: string };
        setLocalError(body.error ?? "Login failed — try again.");
        return;
      }

      onSuccess();
    } catch {
      setLocalError("Network error — try again.");
    } finally {
      setLocalPending(false);
    }
  }

  async function handleDiscoverableOwnerSignIn() {
    setDevicePending(true);
    setDeviceError(null);
    try {
      await signInDiscoverableOwner({ rpId: webAuthnRpId });
      onSuccess();
    } catch (err) {
      setDeviceError(err instanceof Error ? err.message : "Passkey sign-in failed.");
    } finally {
      setDevicePending(false);
    }
  }

  async function handleOwnerSignup(e: React.FormEvent) {
    e.preventDefault();
    if (!ownerSignupName.trim()) {
      setDeviceError("Enter your name to create an owner passkey.");
      return;
    }
    setDevicePending(true);
    setDeviceError(null);
    try {
      await signUpOwnerPasskey({
        ownerName: ownerSignupName,
        rpId: webAuthnRpId,
      });
      onSuccess();
    } catch (err) {
      setDeviceError(err instanceof Error ? err.message : "Failed to create owner passkey.");
    } finally {
      setDevicePending(false);
    }
  }

  async function handleSavedDeviceSignIn() {
    if (!savedDevice) return;
    setDevicePending(true);
    setDeviceError(null);
    try {
      await signInRegisteredDevice(savedDevice.deviceId, { device: savedDevice });
      onSuccess();
    } catch (err) {
      setDeviceError(err instanceof Error ? err.message : "Device sign-in failed.");
    } finally {
      setDevicePending(false);
    }
  }

  async function handleForgetSavedDevice() {
    setDevicePending(true);
    setDeviceError(null);
    try {
      await forgetSavedOwnerDevice();
      setSavedDevice(null);
      setShowPairForm(true);
    } catch (err) {
      setDeviceError(err instanceof Error ? err.message : "Failed to forget saved device.");
    } finally {
      setDevicePending(false);
    }
  }

  async function handlePairSubmit(e: React.FormEvent) {
    e.preventDefault();
    if (!pairInput.trim()) {
      setDeviceError("Enter a pairing code or paste a QR pairing payload.");
      return;
    }
    setDevicePending(true);
    setDeviceError(null);
    try {
      const result = await claimDeviceEnrollment({
        pairingInput: pairInput,
        label: deviceLabel,
      });
      pairingAttemptRef.current += 1;
      pollInFlightRef.current = false;
      signInInFlightRef.current = false;
      setClaimed(result);
      setEnrollmentOutcome("waiting");
    } catch (err) {
      setDeviceError(err instanceof Error ? err.message : "Failed to claim pairing code.");
    } finally {
      setDevicePending(false);
    }
  }

  return (
    <div className="fixed inset-0 flex items-center justify-center bg-bg-primary px-4">
      <div className="w-[440px] max-w-[calc(100vw-2rem)] rounded-btn border border-border-subtle bg-bg-secondary p-7 shadow-[var(--lens-shadow-elevated)]">
        <h1 className="mb-4 text-[15px] font-semibold text-text-normal">
          Enter the console
        </h1>

        {banner && (
          <div
            role="status"
            className="mb-4 rounded-2 border border-[color:var(--lens-alert)]/40 bg-bg-tertiary px-3 py-2 text-[12px] text-[color:var(--lens-alert)]"
          >
            {banner}
          </div>
        )}

        <div
          role="tablist"
          aria-label="Sign-in mode"
          className="mb-5 grid grid-cols-2 gap-1 rounded-btn border border-border-subtle bg-bg-tertiary p-1"
        >
          <button
            type="button"
            role="tab"
            aria-selected={tab === "device"}
            onClick={() => selectTab("device")}
            className={cn(
              "rounded-row px-3 py-1.5 text-[12px] font-semibold outline-none transition-colors",
              "focus-visible:ring-2 focus-visible:ring-[color:var(--lens-focus-halo)]",
              tab === "device"
                ? "bg-[color:var(--lens-fill-active)] text-text-normal"
                : "text-text-muted hover:text-text-normal",
            )}
          >
            Owner Device
          </button>
          <button
            type="button"
            role="tab"
            aria-selected={tab === "local"}
            onClick={() => selectTab("local")}
            className={cn(
              "rounded-row px-3 py-1.5 text-[12px] font-semibold outline-none transition-colors",
              "focus-visible:ring-2 focus-visible:ring-[color:var(--lens-focus-halo)]",
              tab === "local"
                ? "bg-[color:var(--lens-fill-active)] text-text-normal"
                : "text-text-muted hover:text-text-normal",
            )}
          >
            Local Login
          </button>
        </div>

        {tab === "local" ? (
          <form onSubmit={handleLocalSubmit} noValidate>
            <div className="flex flex-col gap-1.5">
              <label
                htmlFor="nexus-login-name"
                className="text-[12px] font-medium text-text-muted"
              >
                Name
              </label>
              <input
                id="nexus-login-name"
                type="text"
                value={name}
                onChange={(e) => setName(e.target.value)}
                placeholder="your name"
                autoFocus
                className="w-full rounded-2 border border-border-subtle bg-bg-tertiary px-3 py-[7px] text-[13px] text-text-normal outline-none focus:ring-2 focus:ring-[color:var(--lens-focus-halo)]"
              />
            </div>
            <div className="mt-3 flex flex-col gap-1.5">
              <label
                htmlFor="nexus-login-password"
                className="text-[12px] font-medium text-text-muted"
              >
                Password
              </label>
              <input
                id="nexus-login-password"
                type="password"
                value={password}
                onChange={(e) => setPassword(e.target.value)}
                placeholder="password"
                className="w-full rounded-2 border border-border-subtle bg-bg-tertiary px-3 py-[7px] text-[13px] text-text-normal outline-none focus:ring-2 focus:ring-[color:var(--lens-focus-halo)]"
              />
            </div>

            {localError && (
              <p role="alert" className="mt-2 text-[12px] text-[color:var(--lens-alert)]">
                {localError}
              </p>
            )}

            <button
              type="submit"
              disabled={localPending}
              className="mt-4 w-full rounded-btn bg-[color:var(--lens-fill-active)] px-4 py-[9px] text-[13px] font-semibold text-text-normal outline-none transition-colors hover:bg-bg-hover disabled:opacity-50"
            >
              {localPending ? "Entering…" : "Enter"}
            </button>
          </form>
        ) : claimed ? (
          <div className="flex flex-col gap-4">
            <div className="rounded-btn border border-border-subtle bg-bg-tertiary p-4 text-center">
              <p className="text-[12px] text-text-muted">Confirmation code</p>
              <p
                data-testid="device-confirmation-code"
                className="mt-1 font-mono text-[28px] font-bold tracking-[0.18em] text-text-normal"
              >
                {claimed.confirmationCode}
              </p>
              <p
                role={enrollmentOutcome === "waiting" ? undefined : "alert"}
                className={cn(
                  "mt-2 text-[12px]",
                  enrollmentOutcome === "waiting"
                    ? "text-text-muted"
                    : "text-[color:var(--lens-alert)]",
                )}
              >
                {enrollmentOutcome === "waiting"
                  ? "Waiting for host approval on your Nexus node…"
                  : enrollmentOutcome === "refused"
                    ? "Pairing request was refused on the host."
                    : "Pairing code expired before approval."}
              </p>
            </div>

            {deviceError && (
              <p role="alert" className="text-[12px] text-[color:var(--lens-alert)]">
                {deviceError}
              </p>
            )}

            <button
              type="button"
              onClick={() => {
                pairingAttemptRef.current += 1;
                pollInFlightRef.current = false;
                signInInFlightRef.current = false;
                setDevicePending(false);
                setClaimed(null);
                setDeviceError(null);
                setShowPairForm(true);
              }}
              className="w-full rounded-btn border border-border-subtle bg-transparent px-4 py-2 text-[12px] font-semibold text-text-muted hover:text-text-normal"
            >
              {enrollmentOutcome === "waiting" ? "Cancel pairing" : "Pair another device"}
            </button>
          </div>
        ) : (
          <div className="flex flex-col gap-4">
            <div
              title="Your passkey and identity are kept by your own Gateways and copied only between machines you own, encrypted end to end. There is no Egregore account."
              className="rounded-2 border border-border-subtle bg-bg-tertiary px-3 py-2 text-[11px] text-text-muted"
            >
              Stays on your machines. Nothing is sent to Egregore&apos;s servers.
            </div>

            {ownerEnrolled && (
              <div className="flex flex-col gap-2 rounded-btn border border-border-subtle bg-bg-tertiary p-3.5">
                <p className="text-[12px] text-text-muted">
                  {ownerNameMeta ? `Owner: ${ownerNameMeta}` : "Owner passkey ready on this Gateway"}
                </p>
                <button
                  type="button"
                  disabled={devicePending || !webAuthnAvailable}
                  onClick={() => void handleDiscoverableOwnerSignIn()}
                  className="w-full rounded-btn bg-[color:var(--lens-fill-active)] px-4 py-[9px] text-[13px] font-semibold text-text-normal outline-none transition-colors hover:bg-bg-hover disabled:opacity-50"
                >
                  {devicePending
                    ? "Signing in…"
                    : ownerNameMeta
                      ? `Sign in as ${ownerNameMeta}`
                      : "Sign in with passkey"}
                </button>
              </div>
            )}

            {ownerEnrolled === false && !pairParam && (
              <div className="flex flex-col gap-2 rounded-btn border border-border-subtle bg-bg-tertiary p-3.5">
                <div className="flex items-center justify-between gap-2">
                  <span className="text-[12px] font-semibold text-text-normal">
                    Claim this workspace
                  </span>
                  <button
                    type="button"
                    onClick={() => {
                      setDeviceError(null);
                      setShowOwnerSignup((prev) => !prev);
                    }}
                    className="text-[11px] text-text-muted underline-offset-2 hover:text-text-normal hover:underline"
                  >
                    {showOwnerSignup ? "Hide owner setup" : "Create owner passkey"}
                  </button>
                </div>
                {showOwnerSignup && (
                  <form onSubmit={(e) => void handleOwnerSignup(e)} className="flex flex-col gap-2.5 pt-1">
                    <div className="flex flex-col gap-1">
                      <label htmlFor="nexus-owner-name" className="text-[11px] font-medium text-text-muted">
                        Your name
                      </label>
                      <input
                        id="nexus-owner-name"
                        type="text"
                        value={ownerSignupName}
                        onChange={(e) => setOwnerSignupName(e.target.value)}
                        placeholder="Earl"
                        className="w-full rounded-2 border border-border-subtle bg-bg-secondary px-3 py-1.5 text-[13px] text-text-normal outline-none focus:ring-2 focus:ring-[color:var(--lens-focus-halo)]"
                      />
                    </div>
                    <button
                      type="submit"
                      disabled={devicePending || !webAuthnAvailable}
                      className="w-full rounded-btn bg-[color:var(--lens-fill-active)] px-4 py-2 text-[12px] font-semibold text-text-normal outline-none transition-colors hover:bg-bg-hover disabled:opacity-50"
                    >
                      {devicePending ? "Creating passkey…" : "Create passkey"}
                    </button>
                  </form>
                )}
              </div>
            )}

            {savedDevice && !showPairForm && (
              <div className="flex flex-col gap-3 rounded-btn border border-border-subtle bg-bg-tertiary p-4">
                <div>
                  <p className="text-[13px] font-semibold text-text-normal">
                    {savedDevice.label}
                  </p>
                  <p className="text-[11px] text-text-faint">
                    {savedDevice.authKind === "webauthn_es256" ? "Passkey (ES256)" : "Device key (Ed25519)"}
                    {" · "}
                    <span className="font-mono">{savedDevice.publicKeyFingerprint.slice(0, 12)}</span>
                  </p>
                </div>

                {!webAuthnAvailable && (
                  <p role="alert" className="rounded-2 border border-[color:var(--lens-alert)]/40 bg-bg-tertiary px-3 py-2 text-[12px] text-[color:var(--lens-alert)]">
                    {webAuthnUnavailableMessage}
                  </p>
                )}

                {deviceError && (
                  <p role="alert" className="text-[12px] text-[color:var(--lens-alert)]">
                    {deviceError}
                  </p>
                )}

                <button
                  type="button"
                  disabled={devicePending || !webAuthnAvailable}
                  onClick={() => void handleSavedDeviceSignIn()}
                  className="w-full rounded-btn bg-[color:var(--lens-fill-active)] px-4 py-[9px] text-[13px] font-semibold text-text-normal outline-none transition-colors hover:bg-bg-hover disabled:opacity-50"
                >
                  {devicePending ? "Signing in…" : `Sign in as ${savedDevice.label}`}
                </button>

                <div className="flex items-center justify-between pt-1 text-[12px]">
                  <button
                    type="button"
                    disabled={devicePending}
                    onClick={() => {
                      setDeviceError(null);
                      setShowPairForm(true);
                    }}
                    className="text-text-muted underline-offset-2 hover:text-text-normal hover:underline"
                  >
                    Pair another device
                  </button>
                  <button
                    type="button"
                    disabled={devicePending}
                    onClick={() => void handleForgetSavedDevice()}
                    className="text-text-faint underline-offset-2 hover:text-[color:var(--lens-alert)] hover:underline"
                  >
                    Forget saved device
                  </button>
                </div>
              </div>
            )}

            {showPairForm && (
              <form onSubmit={handlePairSubmit} noValidate className="flex flex-col gap-3">
                <div className="flex flex-col gap-1.5">
                  <label
                    htmlFor="nexus-device-pair-code"
                    className="text-[12px] font-medium text-text-muted"
                  >
                    Pairing code or QR JSON
                  </label>
                  <textarea
                    id="nexus-device-pair-code"
                    rows={3}
                    value={pairInput}
                    onChange={(e) => setPairInput(e.target.value)}
                    placeholder="nx_pair_... or paste QR JSON"
                    className="w-full rounded-2 border border-border-subtle bg-bg-tertiary px-3 py-2 font-mono text-[12px] text-text-normal outline-none focus:ring-2 focus:ring-[color:var(--lens-focus-halo)]"
                  />
                </div>

                <div className="flex flex-col gap-1.5">
                  <label
                    htmlFor="nexus-device-label"
                    className="text-[12px] font-medium text-text-muted"
                  >
                    Device label
                  </label>
                  <input
                    id="nexus-device-label"
                    type="text"
                    value={deviceLabel}
                    onChange={(e) => setDeviceLabel(e.target.value)}
                    placeholder="My Browser"
                    className="w-full rounded-2 border border-border-subtle bg-bg-tertiary px-3 py-[7px] text-[13px] text-text-normal outline-none focus:ring-2 focus:ring-[color:var(--lens-focus-halo)]"
                  />
                </div>

                {!webAuthnAvailable && (
                  <p role="alert" className="rounded-2 border border-[color:var(--lens-alert)]/40 bg-bg-tertiary px-3 py-2 text-[12px] text-[color:var(--lens-alert)]">
                    {webAuthnUnavailableMessage}
                  </p>
                )}

                {deviceError && (
                  <p role="alert" className="text-[12px] text-[color:var(--lens-alert)]">
                    {deviceError}
                  </p>
                )}

                <button
                  type="submit"
                  disabled={devicePending || !webAuthnAvailable}
                  className="mt-1 w-full rounded-btn bg-[color:var(--lens-fill-active)] px-4 py-[9px] text-[13px] font-semibold text-text-normal outline-none transition-colors hover:bg-bg-hover disabled:opacity-50"
                >
                  {devicePending ? "Pairing…" : "Pair this browser"}
                </button>

                {savedDevice && (
                  <button
                    type="button"
                    disabled={devicePending}
                    onClick={() => {
                      setDeviceError(null);
                      setShowPairForm(false);
                    }}
                    className="text-center text-[12px] text-text-muted underline-offset-2 hover:text-text-normal hover:underline"
                  >
                    Back to saved device ({savedDevice.label})
                  </button>
                )}
              </form>
            )}
          </div>
        )}
      </div>
    </div>
  );
}

// ── Route wrapper ─────────────────────────────────────────────────────────────

function LoginRoute() {
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  return (
    <LoginPage
      onSuccess={() => {
        void queryClient.invalidateQueries({ queryKey: qk.whoami() });
        void navigate({ to: "/" });
      }}
    />
  );
}

export const Route = createFileRoute("/login")({
  component: LoginRoute,
});
