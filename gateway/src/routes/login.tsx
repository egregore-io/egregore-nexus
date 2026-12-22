// /login — Owner Device pairing/sign-in and Local Login form.
// Styling uses Nexus Lens design tokens exclusively.
import { useEffect, useRef, useState } from "react";
import { useQueryClient } from "@tanstack/react-query";
import { createFileRoute, useNavigate } from "@tanstack/react-router";
import { KeyRound, Monitor, ScanLine, ShieldCheck, ShieldX, Smartphone } from "lucide-react";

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
  signInAndroidOwner,
  signInRegisteredDevice,
  signUpOwnerPasskey,
  type ClaimEnrollmentResult,
  type SavedOwnerDevice,
} from "@app/deviceAuth";
import { gatewayFetch } from "@app/gatewayClient";
import {
  FIRST_PASSKEY_DEFAULT,
  REQUIRE_SIGNUP_BEFORE_PAIRING,
  type DeviceRole,
} from "@shared/devicePolicy";
import { qk } from "@shared/queryKeys";
import { lensLogo } from "@shared/lensLogo";
import { cn } from "@shared/ui";

export type LoginTab = "device";

// Only a fixed same-origin target can leave the Webconsole router.
export function isLensLogin() {
  return typeof window !== "undefined" &&
    new URLSearchParams(window.location.search).get("returnTo") === "/lens/";
}

function LensBrand() {
  return (
    <div className="flex min-h-[60px] items-center gap-2 self-start text-[23px] font-semibold tracking-tight">
      <link rel="icon" href={lensLogo} type="image/svg+xml" />
      <link rel="apple-touch-icon" href="/lens-1c-i.png" />
      <img src="/lens-1c-i.png" width={34} height={34} alt="" /> Lens
    </div>
  );
}

export interface LoginPageProps {
  /** Called after a successful passkey sign-in or device pairing. */
  onSuccess: () => void;
  /** Optional overrides for unit testing. */
  initialTab?: LoginTab;
  initialReason?: string;
  initialPair?: string;
  initialIntent?: string;
  firstPasskeyDefault?: DeviceRole;
  requireSignupBeforePairing?: boolean;
  pollIntervalMs?: number;
}

function readSearchParams(): { reason?: string; mode?: string; pair?: string; intent?: string } {
  if (typeof window === "undefined") return {};
  const params = new URLSearchParams(window.location.search);
  return {
    reason: params.get("reason") ?? undefined,
    mode: params.get("mode") ?? undefined,
    pair: params.get("pair") ?? undefined,
    intent: params.get("intent") ?? undefined,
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
  initialReason,
  initialPair,
  initialIntent,
  firstPasskeyDefault,
  requireSignupBeforePairing,
  pollIntervalMs = 1500,
}: LoginPageProps) {
  const query = readSearchParams();
  const reason = initialReason ?? query.reason;
  const pairParam = initialPair ?? query.pair ?? "";
  const isOwnerIntent = (initialIntent ?? query.intent) === "owner";
  const [lensStep, setLensStep] = useState<"entry" | "unpaired" | "revoked" | "pair">(
    pairParam ? "pair" : "entry",
  );

  // Owner Passkey & Device state (passkey-only — no password sign-up form; nothing asks by default).
  const [savedDevice, setSavedDevice] = useState<SavedOwnerDevice | null>(() => loadSavedOwnerDevice());
  const [showPairForm, setShowPairForm] = useState<boolean>(() => !loadSavedOwnerDevice() || Boolean(pairParam));
  const [pairInput, setPairInput] = useState(pairParam);
  const [deviceLabel, setDeviceLabel] = useState(() => detectBrowserDeviceLabel());
  const [devicePending, setDevicePending] = useState(false);
  const [deviceError, setDeviceError] = useState<string | null>(null);
  const [claimed, setClaimed] = useState<ClaimEnrollmentResult | null>(null);
  const [enrollmentOutcome, setEnrollmentOutcome] = useState<"waiting" | "refused" | "expired">("waiting");
  const [directLoopback, setDirectLoopback] = useState<boolean>(false);
  const [ownerEnrolled, setOwnerEnrolled] = useState<boolean | null>(null);
  const [ownerNameMeta, setOwnerNameMeta] = useState<string | null>(null);
  const [webAuthnRpId, setWebAuthnRpId] = useState<string | null>(null);
  const [policyFirstPasskeyDefault, setPolicyFirstPasskeyDefault] = useState<DeviceRole>(
    firstPasskeyDefault ?? FIRST_PASSKEY_DEFAULT,
  );
  const [policyRequireSignupBeforePairing, setPolicyRequireSignupBeforePairing] = useState<boolean>(
    requireSignupBeforePairing ?? REQUIRE_SIGNUP_BEFORE_PAIRING,
  );
  const [ownerSignupName, setOwnerSignupName] = useState("");
  const [showOwnerSignup, setShowOwnerSignup] = useState(false);

  const effectiveFirstPasskeyDefault = firstPasskeyDefault ?? policyFirstPasskeyDefault;
  const effectiveRequireSignupBeforePairing =
    requireSignupBeforePairing ?? policyRequireSignupBeforePairing;
  const pairingBlockedBySignupPolicy =
    effectiveRequireSignupBeforePairing && ownerEnrolled === false && !isOwnerIntent;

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

  // Detect directLoopback, owner enrollment, and policy flags from GET /api/login on mount.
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
          firstPasskeyDefault?: DeviceRole;
          requireSignupBeforePairing?: boolean;
        } | null;
        if (!active) return;
        if (typeof body?.directLoopback === "boolean") {
          setDirectLoopback(body.directLoopback);
        }
        if (typeof body?.ownerEnrolled === "boolean") {
          setOwnerEnrolled(body.ownerEnrolled);
        }
        if (body?.ownerName !== undefined) {
          setOwnerNameMeta(body.ownerName ?? null);
        }
        if (body?.webAuthnRpId !== undefined) {
          setWebAuthnRpId(body.webAuthnRpId ?? null);
        }
        if (body?.firstPasskeyDefault === "owner" || body?.firstPasskeyDefault === "device") {
          setPolicyFirstPasskeyDefault(body.firstPasskeyDefault);
        }
        if (typeof body?.requireSignupBeforePairing === "boolean") {
          setPolicyRequireSignupBeforePairing(body.requireSignupBeforePairing);
        }
      })
      .catch(() => {
        // Ignore probe errors; keep safe defaults (directLoopback=false).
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

  const [handoff, setHandoff] = useState<{ code: string; state: string } | null>(null);
  useEffect(() => {
    if (!handoff) return;
    const timer = window.setTimeout(() => {
      setHandoff(null);
      setDeviceError("The return code expired. Continue with your passkey again.");
    }, 60_000);
    return () => window.clearTimeout(timer);
  }, [handoff]);

  async function handleDiscoverableOwnerSignIn() {
    setDevicePending(true);
    setDeviceError(null);
    try {
      const query = new URLSearchParams(window.location.search);
      if (isLensLogin() && query.has("lensApp")) {
        const state = query.get("state") ?? "";
        const codeChallenge = query.get("code_challenge") ?? "";
        if (query.get("lensApp") !== "android" ||
            ["lensApp", "state", "code_challenge"].some(key => query.getAll(key).length !== 1) ||
            ![state, codeChallenge].every(value => /^[A-Za-z0-9_-]{43}$/.test(value))) {
          throw new Error("Invalid phone sign-in. Start again from Lens.");
        }
        setHandoff(await signInAndroidOwner({ rpId: webAuthnRpId, android: { state, codeChallenge } }));
        return;
      }
      await signInDiscoverableOwner({ rpId: webAuthnRpId });
      onSuccess();
    } catch (err) {
      if (isLensLogin() && err instanceof DeviceApiError && err.code === "device_not_active") {
        setLensStep("revoked");
        return;
      }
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

  if (isLensLogin() && lensStep !== "pair") {
    const revoked = lensStep === "revoked";
    const unpaired = lensStep === "unpaired" || (!revoked && ownerEnrolled === false);
    const button = "flex min-h-12 w-full items-center justify-center gap-2 rounded-bubble text-base font-semibold disabled:opacity-50";
    return (
      <main className="fixed inset-0 overflow-auto bg-bg-primary text-text-normal">
        <div className="mx-auto flex min-h-full max-w-[460px] flex-col items-center px-6 pt-[calc(env(safe-area-inset-top)+8px)] pb-[calc(env(safe-area-inset-bottom)+28px)]">
          <LensBrand />
          <section className="my-auto flex max-w-[290px] flex-col items-center py-6 text-center">
            {revoked ? <ShieldX size={44} /> : unpaired ? <ScanLine size={44} /> :
              <img src="/lens-1c-i.png" width={88} height={88} alt="" />}
            <h1 className="mt-5 mb-2 text-[30px] font-semibold tracking-[-0.035em]">
              {revoked ? "Access revoked" : unpaired ? "Pair this phone" : "Open Lens"}
            </h1>
            <p className="text-base text-text-normal/65 text-pretty">
              {handoff ? "Passkey verified. Return to the Lens app within one minute."
                : revoked ? "This passkey is no longer active. Pair this phone again to continue."
                : unpaired ? "In Nexus, open Devices on your desktop and approve this phone as an owner."
                : "Use your passkey to open this workspace on your phone."}
            </p>
          </section>
          <div className="flex w-full items-center gap-2.5 px-1 py-4 text-[13px]">
            <Monitor size={22} />
            <div className="min-w-0 flex-1">
              <p className="truncate text-base font-medium">{ownerNameMeta ? `${ownerNameMeta}’s desktop` : "Your desktop"}</p>
              <p className="text-text-normal/65">Nexus relay</p>
            </div>
            {ownerEnrolled !== null && <><span className="size-[7px] rounded-full bg-online" />Online</>}
          </div>
          {(!webAuthnAvailable || deviceError) && (
            <p role="alert" className="mb-4 text-sm text-alert">
              {webAuthnAvailable ? deviceError : webAuthnUnavailableMessage}
            </p>
          )}
          {handoff ? (
            <a className={cn(button, "bg-text-normal text-bg-primary")} rel="noreferrer"
              href={`intent://passkey/finish?code=${handoff.code}&state=${handoff.state}#Intent;scheme=io.egregorelabs.lens.phone;package=io.egregorelabs.lens.phone;end`}>
              Return to Lens
            </a>
          ) : (
          <button type="button" className={cn(button, "bg-text-normal text-bg-primary hover:bg-text-read")}
            disabled={devicePending || (!webAuthnAvailable && !revoked && !unpaired)}
            onClick={() => {
              if (revoked) setLensStep("unpaired");
              else if (unpaired) {
                setShowPairForm(true);
                setLensStep("pair");
              } else void handleDiscoverableOwnerSignIn();
            }}>
            {revoked ? "Pair again" : unpaired ? <><Smartphone size={18} />Request pairing</>
              : <><KeyRound size={18} />{devicePending ? "Signing in…" : "Continue with passkey"}</>}
          </button>
          )}
          {unpaired && (
            <button type="button" className={cn(button, "mt-2 bg-bg-hover")}
              onClick={() => ownerEnrolled === false ? window.location.reload() : setLensStep("entry")}>
              I’ve paired this phone
            </button>
          )}
          {!handoff && !revoked && !unpaired && (
            <button type="button" disabled={devicePending} className="mt-2 flex min-h-11 items-center gap-2 text-sm text-text-muted"
              onClick={() => { setDeviceError(null); setLensStep("unpaired"); }}>
              <ShieldCheck size={16} /> Pair this phone as an owner
            </button>
          )}
        </div>
      </main>
    );
  }

  return (
    <div className="fixed inset-0 flex items-center justify-center overflow-y-auto bg-bg-primary px-4 pb-[env(safe-area-inset-bottom)] pt-[env(safe-area-inset-top)]">
      <div
        data-login-card=""
        className="w-[440px] max-w-[calc(100vw-2rem)] rounded-btn border border-border-subtle bg-bg-secondary p-7 shadow-[var(--lens-shadow-elevated)] max-sm:max-w-full max-sm:border-0 max-sm:bg-transparent max-sm:px-1 max-sm:shadow-none"
      >
        {isLensLogin() && <LensBrand />}
        <h1 className="mb-4 text-[15px] font-semibold text-text-normal">
          {isOwnerIntent ? "Claim ownership with a passkey" : "Sign in with passkey"}
        </h1>

        {banner && (
          <div
            role="status"
            className="mb-4 rounded-2 border border-[color:var(--lens-alert)]/40 bg-bg-tertiary px-3 py-2 text-[12px] text-[color:var(--lens-alert)]"
          >
            {banner}
          </div>
        )}

        {claimed ? (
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
                  ? isOwnerIntent
                    ? "Waiting for host approval to claim ownership on your Nexus node…"
                    : "Waiting for host approval on your Nexus node…"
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

            {isOwnerIntent && (
              <p className="text-[12px] text-text-muted">
                Confirm this pairing request to create an owner passkey for this Gateway.
              </p>
            )}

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

            {directLoopback &&
              ownerEnrolled === false &&
              !pairParam &&
              effectiveFirstPasskeyDefault === "owner" && (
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
                          placeholder="Owner"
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

            {pairingBlockedBySignupPolicy && (
              <p
                role="status"
                className="rounded-2 border border-border-subtle bg-bg-tertiary px-3 py-2 text-[12px] text-text-muted"
              >
                Owner passkey signup is required on the host before pairing additional devices.
              </p>
            )}

            {showPairForm && !pairingBlockedBySignupPolicy && (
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
                  {devicePending
                    ? isOwnerIntent
                      ? "Creating passkey…"
                      : "Pairing…"
                    : isOwnerIntent
                      ? "Create owner passkey"
                      : "Pair this browser"}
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
        if (isLensLogin()) {
          window.location.replace("/lens/");
          return;
        }
        void queryClient.invalidateQueries({ queryKey: qk.whoami() });
        void navigate({ to: "/" });
      }}
    />
  );
}

export const Route = createFileRoute("/login")({
  component: LoginRoute,
});
