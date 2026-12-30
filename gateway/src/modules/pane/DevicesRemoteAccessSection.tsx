// DevicesRemoteAccessSection — Local-host Admin panel for Owner Devices (T-956)
// and per-node Remote Access toggle/carrier policy (T-957).
import { useEffect, useState } from "react";
import * as Dialog from "@radix-ui/react-dialog";

import { useCurrentIdentity } from "@app/identity";
import { renderQrSvg } from "@app/qrSvg";
import type {
  DeviceEnrollmentRecordDto,
  DeviceOperateAction,
  DeviceScope,
  IssuedEnrollmentDto,
  OwnerDeviceRecordDto,
  RemoteDeviceResourcesDto,
} from "@shared/readView";
import {
  FIRST_PASSKEY_DEFAULT,
  REQUIRE_SIGNUP_BEFORE_PAIRING,
} from "@shared/devicePolicy";
import { cn } from "@shared/ui";

import {
  useApproveEnrollment,
  useDevicesOverview,
  useIssueEnrollment,
  useRefuseEnrollment,
  useRevokeDevice,
  useUpdateDeviceGrants,
  useUpdateRemoteAccess,
} from "./liveData";
import { GatewayRequestError } from "./remoteMember";

const CARRIER_MODES = ["none", "direct", "proxy", "relay"] as const;
type CarrierMode = (typeof CARRIER_MODES)[number];

const DEVICE_SCOPES: ReadonlyArray<{ scope: DeviceScope; label: string }> = [
  { scope: "read", label: "Read" },
  { scope: "message", label: "Message" },
  { scope: "operate", label: "Operate" },
];

const OPERATE_ACTIONS: ReadonlyArray<{ action: DeviceOperateAction; label: string }> = [
  { action: "stop", label: "Stop" },
  { action: "resume", label: "Resume" },
  { action: "launch", label: "Launch" },
];

function emptyResources(): RemoteDeviceResourcesDto {
  return {
    agentIds: [],
    threadIds: [],
    projectIds: [],
    operateActions: [],
    denyAgentIds: [],
    denyThreadIds: [],
  };
}

function parseCsvIds(raw: string): string[] {
  return [...new Set(raw.split(",").map((s) => s.trim()).filter(Boolean))];
}

function formatCountdown(expiresAt: number, now: number): string {
  const remainingMs = Math.max(0, expiresAt - now);
  if (remainingMs === 0) return "Expired";
  const totalSec = Math.ceil(remainingMs / 1000);
  const mins = Math.floor(totalSec / 60);
  const secs = totalSec % 60;
  return `${mins}m ${String(secs).padStart(2, "0")}s`;
}

export function formatLastSeen(lastSeenAt: number | null): string {
  if (!lastSeenAt) return "Never";
  const diffSec = Math.max(0, Math.round((Date.now() - lastSeenAt) / 1000));
  if (diffSec < 60) return `${diffSec}s ago`;
  const mins = Math.round(diffSec / 60);
  if (mins < 60) return `${mins}m ago`;
  const hrs = Math.round(mins / 60);
  if (hrs < 24) return `${hrs}h ago`;
  return `${Math.round(hrs / 24)}d ago`;
}

export function errorMessageOf(error: unknown, fallback: string): string {
  if (error instanceof Error && error.message) return error.message;
  return fallback;
}

export interface PairingModalProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  issued: IssuedEnrollmentDto | null;
  error: string | null;
  pending: boolean;
}

export function PairingModal({ open, onOpenChange, issued, error, pending }: PairingModalProps) {
  const [now, setNow] = useState(() => Date.now());
  const [copied, setCopied] = useState<"lens" | "code" | null>(null);

  useEffect(() => {
    if (!open || !issued) return;
    setNow(Date.now());
    setCopied(null);
    const timer = setInterval(() => setNow(Date.now()), 1000);
    return () => clearInterval(timer);
  }, [open, issued]);

  async function handleCopyCode(kind: "lens" | "code") {
    if (!issued) return;
    try {
      await navigator.clipboard.writeText(kind === "lens" ? JSON.stringify(issued.qrPayload) : issued.pairingCode);
      setCopied(kind);
      setTimeout(() => setCopied(null), 2000);
    } catch {
      // Ignore clipboard failures in restricted environments.
    }
  }

  const qrSvg = issued ? renderQrSvg(JSON.stringify(issued.qrPayload), { className: "h-48 w-48" }) : "";

  return (
    <Dialog.Root open={open} onOpenChange={onOpenChange}>
      <Dialog.Portal>
        <Dialog.Overlay className="fixed inset-0 z-[400] bg-[color:var(--lens-scrim)] backdrop-blur-[1px]" />
        <Dialog.Content
          className={cn(
            "fixed left-1/2 top-1/2 z-[400] w-[440px] max-w-[calc(100vw-2rem)]",
            "-translate-x-1/2 -translate-y-1/2",
            "rounded-btn border border-border-subtle bg-bg-secondary p-6",
            "shadow-[var(--lens-shadow-elevated)] outline-none",
            "focus-visible:ring-2 focus-visible:ring-[color:var(--lens-focus-halo)]",
          )}
          aria-describedby="pair-device-modal-desc"
        >
          <div className="mb-4 flex items-center justify-between">
            <Dialog.Title className="text-[15px] font-semibold text-text-normal">
              Pair an owner device
            </Dialog.Title>
            <Dialog.Close
              aria-label="Close"
              className="grid h-[26px] w-[26px] place-items-center rounded-btn text-text-muted outline-none transition-colors hover:bg-[color:var(--lens-fill-active)] hover:text-text-normal focus-visible:ring-2 focus-visible:ring-[color:var(--lens-focus-halo)]"
            >
              <span aria-hidden="true" className="text-[18px] leading-none">
                ×
              </span>
            </Dialog.Close>
          </div>

          <p id="pair-device-modal-desc" className="mb-4 text-[12px] text-text-muted">
            Scan this QR code or enter the pairing code on your remote browser or phone, then
            confirm the matching 6-digit code below.
          </p>

          {pending && (
            <p className="py-8 text-center text-[13px] text-text-muted">
              Generating pairing code…
            </p>
          )}

          {error && (
            <p role="alert" className="mb-3 text-[12px] text-[color:var(--lens-alert)]">
              {error}
            </p>
          )}

          {issued && !pending && (
            <div className="flex flex-col items-center gap-4">
              <div
                data-testid="pairing-qr-svg"
                className="overflow-hidden rounded-btn border border-border-subtle p-2"
                dangerouslySetInnerHTML={{ __html: qrSvg }}
              />

              <div className="w-full rounded-2 border border-border-subtle bg-bg-tertiary p-3">
                <div className="flex items-center justify-between gap-2">
                  <span className="text-[11px] font-medium text-text-muted">Pairing code</span>
                  <button type="button" onClick={() => void handleCopyCode("lens")}
                    className="rounded-2 border border-border-subtle px-2 py-0.5 text-[11px] font-semibold text-text-normal hover:bg-[color:var(--lens-fill-active)]">
                    {copied === "lens" ? "Copied" : "Copy for Lens"}
                  </button>
                  <button
                    type="button"
                    onClick={() => {
                      void handleCopyCode("code");
                    }}
                    className="rounded-2 border border-border-subtle px-2 py-0.5 text-[11px] font-semibold text-text-normal hover:bg-[color:var(--lens-fill-active)]"
                  >
                    {copied === "code" ? "Copied" : "Copy code"}
                  </button>
                </div>
                <p
                  data-testid="issued-pairing-code"
                  className="mt-1 break-all font-mono text-[12px] text-text-normal"
                >
                  {issued.pairingCode}
                </p>
              </div>

              <div className="flex w-full items-center justify-between rounded-2 border border-border-subtle bg-bg-tertiary px-3 py-2.5">
                <div>
                  <span className="block text-[11px] text-text-muted">Confirmation code</span>
                  <span
                    data-testid="issued-confirmation-code"
                    className="font-mono text-[18px] font-bold tracking-[0.14em] text-text-normal"
                  >
                    {issued.confirmationCode}
                  </span>
                </div>
                <div className="text-right">
                  <span className="block text-[11px] text-text-muted">Expires in</span>
                  <span
                    data-testid="issued-expiry-timer"
                    className="font-mono text-[13px] font-semibold text-text-normal"
                  >
                    {formatCountdown(issued.expiresAt, now)}
                  </span>
                </div>
              </div>
            </div>
          )}
        </Dialog.Content>
      </Dialog.Portal>
    </Dialog.Root>
  );
}

export function DevicesRemoteAccessSection() {
  const identity = useCurrentIdentity().data;
  const isDevicePrincipal = Boolean(identity?.devicePrincipal);
  const overviewQuery = useDevicesOverview(!isDevicePrincipal);

  const issueEnrollment = useIssueEnrollment();
  const approveEnrollment = useApproveEnrollment();
  const refuseEnrollment = useRefuseEnrollment();
  const updateGrants = useUpdateDeviceGrants();
  const revokeDevice = useRevokeDevice();
  const updateRemoteAccess = useUpdateRemoteAccess();

  const [raEnabled, setRaEnabled] = useState(false);
  const [carrierMode, setCarrierMode] = useState<CarrierMode>("direct");
  const [publicUrl, setPublicUrl] = useState("");
  const [relayUrl, setRelayUrl] = useState("");
  const [relayConsentAccepted, setRelayConsentAccepted] = useState(false);
  const [raSavedNotice, setRaSavedNotice] = useState<string | null>(null);
  const [raError, setRaError] = useState<string | null>(null);

  const [pairModalOpen, setPairModalOpen] = useState(false);
  const [issuedEnrollment, setIssuedEnrollment] = useState<IssuedEnrollmentDto | null>(null);
  const [pairError, setPairError] = useState<string | null>(null);
  const [actionError, setActionError] = useState<string | null>(null);
  const [resourceDrafts, setResourceDrafts] = useState<
    Record<string, { agentIdsText: string; threadIdsText: string; operateActions: DeviceOperateAction[] }>
  >({});

  const overview = overviewQuery.data;

  useEffect(() => {
    if (!overview) return;
    setRaEnabled(overview.remoteAccess.enabled);
    setCarrierMode(overview.remoteAccess.carrierMode);
    setPublicUrl(overview.remoteAccess.publicUrl ?? "");
    const fallbackRelay =
      overview.remoteAccess.carrierMode === "relay"
        ? (overview.remoteAccess.defaultRelayUrl ?? "")
        : "";
    setRelayUrl(overview.remoteAccess.relayUrl ?? fallbackRelay);
    setRelayConsentAccepted(Boolean(overview.remoteAccess.relayConsentAt));
    const drafts: Record<string, { agentIdsText: string; threadIdsText: string; operateActions: DeviceOperateAction[] }> = {};
    for (const dev of overview.devices) {
      const res = dev.resources ?? emptyResources();
      drafts[dev.deviceId] = {
        agentIdsText: res.agentIds.join(", "),
        threadIdsText: res.threadIds.join(", "),
        operateActions: [...res.operateActions],
      };
    }
    setResourceDrafts(drafts);
  }, [overview]);

  const forbidden =
    isDevicePrincipal ||
    (overviewQuery.error instanceof GatewayRequestError &&
      (overviewQuery.error.status === 403 || overviewQuery.error.status === 401));

  if (forbidden) {
    return (
      <section aria-label="Owner devices and Remote Access" className="mt-8">
        <div className="rounded-btn border border-border-subtle bg-bg-secondary p-4 text-[13px] text-text-muted">
          Owner device management and Remote Access settings require local host access.
        </div>
      </section>
    );
  }

  const switchingOff = Boolean(overview?.remoteAccess.enabled && !raEnabled);
  const firstPasskeyDefault = overview?.firstPasskeyDefault ?? FIRST_PASSKEY_DEFAULT;
  const requireSignupBeforePairing =
    overview?.requireSignupBeforePairing ?? REQUIRE_SIGNUP_BEFORE_PAIRING;
  const pairingBlockedUntilOwnerSignup =
    requireSignupBeforePairing && overview?.ownerEnrolled === false;
  const pendingApprovals: DeviceEnrollmentRecordDto[] = (overview?.enrollments ?? []).filter(
    (e) => e.status === "claimed",
  );
  const devices: OwnerDeviceRecordDto[] = overview?.devices ?? [];

  async function handleSaveRemoteAccess(e: React.FormEvent) {
    e.preventDefault();
    setRaSavedNotice(null);
    setRaError(null);
    if (raEnabled && carrierMode === "relay") {
      if (!relayUrl.trim()) {
        setRaError("Enter a relay URL to use relay mode.");
        return;
      }
      if (!relayConsentAccepted) {
        setRaError("Accept the relay traffic notice before turning on relay mode.");
        return;
      }
    }
    try {
      await updateRemoteAccess.mutateAsync({
        enabled: raEnabled,
        carrierMode,
        publicUrl: publicUrl.trim() || null,
        relayUrl: relayUrl.trim() || null,
        ...(carrierMode === "relay" && relayConsentAccepted ? { relayConsentAccepted: true } : {}),
      });
      setRaSavedNotice("Remote Access settings saved.");
    } catch (err) {
      setRaError(errorMessageOf(err, "Failed to update Remote Access settings."));
    }
  }

  async function handleOpenPairModal() {
    if (pairingBlockedUntilOwnerSignup) {
      setActionError("Create an owner passkey before pairing additional devices.");
      return;
    }
    setPairError(null);
    setIssuedEnrollment(null);
    setPairModalOpen(true);
    try {
      const issued = await issueEnrollment.mutateAsync({});
      setIssuedEnrollment(issued);
    } catch (err) {
      setPairError(errorMessageOf(err, "Failed to issue pairing code."));
    }
  }

  async function handleApprove(
    enrollment: DeviceEnrollmentRecordDto,
    role?: "device" | "owner",
  ) {
    setActionError(null);
    try {
      await approveEnrollment.mutateAsync({
        enrollmentId: enrollment.enrollmentId,
        confirmationCode: enrollment.confirmationCode,
        ...(role === "owner"
          ? { role, ownerName: overview?.ownerName ?? "Owner" }
          : { scopes: ["read"] }),
      });
    } catch (err) {
      setActionError(errorMessageOf(err, "Failed to approve device."));
    }
  }

  async function handleRefuse(enrollment: DeviceEnrollmentRecordDto) {
    setActionError(null);
    try {
      await refuseEnrollment.mutateAsync({
        enrollmentId: enrollment.enrollmentId,
      });
    } catch (err) {
      setActionError(errorMessageOf(err, "Failed to refuse device."));
    }
  }

  async function handleToggleScope(device: OwnerDeviceRecordDto, scope: DeviceScope, checked: boolean) {
    setActionError(null);
    const nextSet = new Set<DeviceScope>(device.scopes);
    if (checked) nextSet.add(scope);
    else nextSet.delete(scope);
    const nextScopes = DEVICE_SCOPES.map((s) => s.scope).filter((s) => nextSet.has(s));
    const draft = resourceDrafts[device.deviceId];
    const base = device.resources ?? emptyResources();
    const resources: RemoteDeviceResourcesDto = draft
      ? {
          ...base,
          agentIds: parseCsvIds(draft.agentIdsText),
          threadIds: parseCsvIds(draft.threadIdsText),
          operateActions: draft.operateActions,
        }
      : base;
    try {
      await updateGrants.mutateAsync({ deviceId: device.deviceId, scopes: nextScopes, resources });
    } catch (err) {
      setActionError(errorMessageOf(err, "Failed to update device grants."));
    }
  }

  async function handleSaveResources(device: OwnerDeviceRecordDto) {
    setActionError(null);
    const draft = resourceDrafts[device.deviceId];
    const base = device.resources ?? emptyResources();
    const resources: RemoteDeviceResourcesDto = draft
      ? {
          ...base,
          agentIds: parseCsvIds(draft.agentIdsText),
          threadIds: parseCsvIds(draft.threadIdsText),
          operateActions: draft.operateActions,
        }
      : base;
    try {
      await updateGrants.mutateAsync({
        deviceId: device.deviceId,
        scopes: device.scopes,
        resources,
      });
    } catch (err) {
      setActionError(errorMessageOf(err, "Failed to save device resource grants."));
    }
  }

  async function handleRevoke(device: OwnerDeviceRecordDto) {
    setActionError(null);
    try {
      await revokeDevice.mutateAsync({ deviceId: device.deviceId });
    } catch (err) {
      setActionError(errorMessageOf(err, "Failed to revoke device."));
    }
  }

  return (
    <section aria-label="Owner devices and Remote Access" className="mt-8 flex flex-col gap-6">
      {/* Remote Access card (T-957) */}
      <div className="rounded-btn border border-border-subtle bg-bg-secondary p-5">
        <div className="mb-3 flex items-center justify-between gap-3">
          <div>
            <h2 className="text-[15px] font-semibold text-text-normal">Remote Access</h2>
            <p className="mt-0.5 text-[12px] text-text-muted">
              Node-to-node peer links stay connected when Remote Access is OFF
            </p>
          </div>
          <span
            className={cn(
              "rounded-pill border px-2.5 py-0.5 text-[11px] font-semibold",
              overview?.remoteAccess.enabled
                ? "border-online/40 text-online"
                : "border-border-subtle text-text-muted",
            )}
          >
            {overview?.remoteAccess.enabled ? "Enabled" : "Off"}
          </span>
        </div>

        <form onSubmit={(e) => { void handleSaveRemoteAccess(e); }} className="flex flex-col gap-4">
          <label className="flex items-center gap-2.5 text-[13px] font-medium text-text-normal">
            <input
              type="checkbox"
              checked={raEnabled}
              onChange={(e) => {
                const checked = e.target.checked;
                setRaSavedNotice(null);
                setRaEnabled(checked);
                if (checked && carrierMode === "none") {
                  setCarrierMode("direct");
                }
              }}
            />
            Allow remote owner devices to sign in to this node
          </label>

          {switchingOff && (
            <div
              role="alert"
              className="rounded-2 border border-[color:var(--lens-alert)]/40 bg-bg-tertiary px-3 py-2 text-[12px] text-[color:var(--lens-alert)]"
            >
              Switching Remote Access OFF immediately disconnects all remote device sessions.
            </div>
          )}

          <div className="grid grid-cols-1 gap-3 sm:grid-cols-3">
            <div className="flex flex-col gap-1">
              <label htmlFor="ra-carrier-mode" className="text-[12px] font-medium text-text-muted">
                Carrier mode
              </label>
              <select
                id="ra-carrier-mode"
                value={carrierMode}
                onChange={(e) => {
                  const nextMode = e.target.value as CarrierMode;
                  setCarrierMode(nextMode);
                  if (nextMode !== "relay") {
                    setRelayConsentAccepted(false);
                  }
                }}
                className="rounded-2 border border-border-subtle bg-bg-tertiary px-3 py-[7px] text-[13px] text-text-normal outline-none focus:ring-2 focus:ring-[color:var(--lens-focus-halo)]"
              >
                {CARRIER_MODES.map((m) => (
                  <option key={m} value={m}>
                    {m}
                  </option>
                ))}
              </select>
            </div>

            <div className="flex flex-col gap-1">
              <label htmlFor="ra-public-url" className="text-[12px] font-medium text-text-muted">
                Public URL
              </label>
              <input
                id="ra-public-url"
                type="url"
                value={publicUrl}
                onChange={(e) => setPublicUrl(e.target.value)}
                placeholder="https://node.example.com"
                className="rounded-2 border border-border-subtle bg-bg-tertiary px-3 py-[7px] text-[13px] text-text-normal placeholder:text-text-faint outline-none focus:ring-2 focus:ring-[color:var(--lens-focus-halo)]"
              />
            </div>

            <div className="flex flex-col gap-1">
              <label htmlFor="ra-relay-url" className="text-[12px] font-medium text-text-muted">
                Relay URL
              </label>
              <input
                id="ra-relay-url"
                type="url"
                value={relayUrl}
                onChange={(e) => setRelayUrl(e.target.value)}
                placeholder={overview?.remoteAccess.defaultRelayUrl ?? "https://relay.example.com"}
                className="rounded-2 border border-border-subtle bg-bg-tertiary px-3 py-[7px] text-[13px] text-text-normal placeholder:text-text-faint outline-none focus:ring-2 focus:ring-[color:var(--lens-focus-halo)]"
              />
            </div>
          </div>

          {carrierMode !== "relay" ? (
            <p className="text-[12px] text-text-muted">
              Your network only. Nothing leaves it.
            </p>
          ) : (
            <div
              title="Totals only, like request counts. No IPs, no content."
              className="rounded-2 border border-border-subtle bg-bg-tertiary p-3 text-[12px] text-text-muted"
            >
              <label className="flex items-start gap-2.5 text-text-normal">
                <input
                  type="checkbox"
                  checked={relayConsentAccepted}
                  onChange={(e) => setRelayConsentAccepted(e.target.checked)}
                />
                <span>
                  Traffic passes through our relay encrypted. We don&apos;t store your data, we only count traffic.
                </span>
              </label>
            </div>
          )}

          {raError && (
            <p role="alert" className="text-[12px] text-[color:var(--lens-alert)]">
              {raError}
            </p>
          )}
          {raSavedNotice && (
            <p role="status" className="text-[12px] text-online">
              {raSavedNotice}
            </p>
          )}

          <div className="flex justify-end">
            <button
              type="submit"
              disabled={updateRemoteAccess.isPending}
              className="rounded-pill border border-border-subtle bg-[color:var(--lens-fill-active)] px-4 py-[7px] text-[13px] font-semibold text-text-normal outline-none transition-colors hover:border-[color:var(--lens-focus-halo)] hover:bg-bg-hover disabled:opacity-50"
            >
              {updateRemoteAccess.isPending ? "Saving…" : "Save Remote Access"}
            </button>
          </div>
        </form>
      </div>

      {/* Owner Devices card (T-956) */}
      <div className="rounded-btn border border-border-subtle bg-bg-secondary p-5">
        <div className="mb-4 flex items-center justify-between gap-3">
          <div>
            <h2 className="text-[15px] font-semibold text-text-normal">Owner Devices</h2>
            <p className="mt-0.5 text-[12px] text-text-muted">
              Pair your phone or remote browser and grant Read, Message, or Operate scopes.
            </p>
          </div>
          <button
            type="button"
            disabled={pairingBlockedUntilOwnerSignup}
            onClick={() => {
              void handleOpenPairModal();
            }}
            className="rounded-pill border border-border-subtle bg-[color:var(--lens-fill-active)] px-4 py-[7px] text-[13px] font-semibold text-text-normal outline-none transition-colors hover:border-[color:var(--lens-focus-halo)] hover:bg-bg-hover disabled:opacity-50"
          >
            Pair a device
          </button>
        </div>

        {pairingBlockedUntilOwnerSignup && (
          <p role="status" className="mb-3 text-[12px] text-text-muted">
            Create an owner passkey before pairing additional devices.
          </p>
        )}

        {actionError && (
          <p role="alert" className="mb-3 text-[12px] text-[color:var(--lens-alert)]">
            {actionError}
          </p>
        )}

        {/* Pending approvals */}
        {pendingApprovals.length > 0 && (
          <div className="mb-5">
            <h3 className="mb-2 text-[12px] font-semibold uppercase tracking-[0.04em] text-text-muted">
              Pending approvals
            </h3>
            <ul className="flex flex-col gap-2">
              {pendingApprovals.map((e) => (
                <li
                  key={e.enrollmentId}
                  className="flex flex-wrap items-center justify-between gap-3 rounded-2 border border-border-subtle bg-bg-tertiary px-3.5 py-2.5"
                >
                  <div>
                    <p className="text-[13px] font-semibold text-text-normal">
                      {e.label ?? "Unnamed device"}
                    </p>
                    <p className="text-[11px] text-text-muted">
                      {e.deviceKind ?? "browser"} · {e.authKind ?? "ed25519"} · Code{" "}
                      <span className="font-mono font-semibold text-text-normal">
                        {e.confirmationCode}
                      </span>
                    </p>
                  </div>
                  <div className="flex items-center gap-2">
                    <button
                      type="button"
                      disabled={approveEnrollment.isPending || refuseEnrollment.isPending}
                      onClick={() => {
                        void handleApprove(e);
                      }}
                      className={cn(
                        "rounded-pill border border-border-subtle px-3 py-1 text-[12px] font-semibold text-text-normal hover:bg-bg-hover disabled:opacity-50",
                        (!overview?.ownerEnrolled && firstPasskeyDefault === "device") ||
                          overview?.ownerEnrolled
                          ? "bg-[color:var(--lens-fill-active)]"
                          : undefined,
                      )}
                    >
                      Approve (Read-only)
                    </button>
                    {e.authKind === "webauthn_es256" && (
                      <button
                        type="button"
                        disabled={approveEnrollment.isPending || refuseEnrollment.isPending}
                        onClick={() => {
                          void handleApprove(e, "owner");
                        }}
                        className={cn(
                          "rounded-pill border border-border-subtle px-3 py-1 text-[12px] font-semibold text-text-normal hover:bg-bg-hover disabled:opacity-50",
                          !overview?.ownerEnrolled && firstPasskeyDefault === "owner"
                            ? "bg-[color:var(--lens-fill-active)]"
                            : undefined,
                        )}
                      >
                        Approve as Owner
                      </button>
                    )}
                    <button
                      type="button"
                      disabled={approveEnrollment.isPending || refuseEnrollment.isPending}
                      onClick={() => {
                        void handleRefuse(e);
                      }}
                      className="rounded-pill border border-[color:var(--lens-alert)]/40 px-3 py-1 text-[12px] font-semibold text-[color:var(--lens-alert)] hover:bg-[color:var(--lens-alert)]/10 disabled:opacity-50"
                    >
                      Refuse
                    </button>
                  </div>
                </li>
              ))}
            </ul>
          </div>
        )}

        {/* Registered devices */}
        {overviewQuery.isLoading ? (
          <p className="py-6 text-center text-[13px] text-text-muted">Loading devices…</p>
        ) : devices.length === 0 ? (
          <div className="rounded-2 border border-border-subtle px-4 py-8 text-center text-[13px] text-text-muted">
            No paired owner devices yet.
          </div>
        ) : (
          <div className="overflow-x-auto">
            <table className="w-full overflow-hidden rounded-btn border border-border-subtle border-separate border-spacing-0">
              <thead>
                <tr>
                  <th className="border-b border-border-subtle bg-bg-tertiary px-3.5 py-2 text-left text-[11px] font-bold text-text-normal">
                    Device
                  </th>
                  <th className="border-b border-border-subtle bg-bg-tertiary px-3.5 py-2 text-left text-[11px] font-bold text-text-normal">
                    Status
                  </th>
                  <th className="border-b border-border-subtle bg-bg-tertiary px-3.5 py-2 text-left text-[11px] font-bold text-text-normal">
                    Last seen
                  </th>
                  <th className="border-b border-border-subtle bg-bg-tertiary px-3.5 py-2 text-left text-[11px] font-bold text-text-normal">
                    Scopes
                  </th>
                  <th className="border-b border-border-subtle bg-bg-tertiary px-3.5 py-2 text-left text-[11px] font-bold text-text-normal" />
                </tr>
              </thead>
              <tbody>
                {devices.map((d, idx) => {
                  const last = idx === devices.length - 1;
                  const active = d.status === "active";
                  const cell = cn("px-3.5 py-2.5 text-[13px] text-text-read", !last && "border-b border-border-subtle");
                  return (
                    <tr key={d.deviceId} className="hover:[&>td]:bg-[color:var(--lens-fill-hover)]">
                      <td className={cell}>
                        <div className="font-semibold text-text-normal">{d.label}</div>
                        <div className="text-[11px] text-text-faint">
                          {d.deviceKind} · {d.authKind} · rev {d.grantRevision ?? 1}
                        </div>
                        {d.operateExpiresAt && (
                          <div className="text-[10px] text-text-muted">
                            Operate expires in {formatCountdown(d.operateExpiresAt, Date.now())}
                          </div>
                        )}
                      </td>
                      <td className={cell}>
                        <span
                          className={cn(
                            "text-[12px] font-semibold",
                            active ? "text-online" : "text-[color:var(--lens-alert)]",
                          )}
                        >
                          {d.status}
                        </span>
                      </td>
                      <td className={cell}>{formatLastSeen(d.lastSeenAt)}</td>
                      <td className={cell}>
                        {d.role === "owner" ? (
                          <div className="inline-flex items-center gap-2 rounded-pill border border-online/40 px-2.5 py-0.5 text-[11px] font-semibold text-online">
                            Owner (full rights)
                          </div>
                        ) : (
                          <div className="flex flex-col gap-2">
                            <div className="flex flex-wrap items-center gap-3">
                              {DEVICE_SCOPES.map(({ scope, label }) => {
                                const checked = d.scopes.includes(scope);
                                return (
                                  <label
                                    key={scope}
                                    className={cn(
                                      "flex items-center gap-1.5 text-[12px]",
                                      active ? "text-text-normal" : "text-text-faint",
                                    )}
                                  >
                                    <input
                                      type="checkbox"
                                      aria-label={`${d.label} ${label} scope`}
                                      checked={checked}
                                      disabled={!active || updateGrants.isPending}
                                      onChange={(e) => {
                                        void handleToggleScope(d, scope, e.target.checked);
                                      }}
                                    />
                                    {label}
                                  </label>
                                );
                              })}
                            </div>
                            {active && (
                              <div className="flex flex-col gap-1.5 rounded-2 border border-border-subtle bg-bg-tertiary p-2">
                                <div className="grid grid-cols-1 gap-1.5 sm:grid-cols-2">
                                  <input
                                    type="text"
                                    aria-label={`${d.label} allowed agent IDs`}
                                    placeholder="Allowed Agent IDs (comma-separated)"
                                    value={resourceDrafts[d.deviceId]?.agentIdsText ?? ""}
                                    disabled={updateGrants.isPending}
                                    onChange={(e) => {
                                      const val = e.target.value;
                                      setResourceDrafts((prev) => ({
                                        ...prev,
                                        [d.deviceId]: {
                                          agentIdsText: val,
                                          threadIdsText: prev[d.deviceId]?.threadIdsText ?? "",
                                          operateActions: prev[d.deviceId]?.operateActions ?? [],
                                        },
                                      }));
                                    }}
                                    className="rounded-2 border border-border-subtle bg-bg-secondary px-2 py-1 font-mono text-[11px] text-text-normal placeholder:text-text-faint outline-none focus:ring-1 focus:ring-[color:var(--lens-focus-halo)]"
                                  />
                                  <input
                                    type="text"
                                    aria-label={`${d.label} allowed thread IDs`}
                                    placeholder="Allowed Thread IDs (comma-separated)"
                                    value={resourceDrafts[d.deviceId]?.threadIdsText ?? ""}
                                    disabled={updateGrants.isPending}
                                    onChange={(e) => {
                                      const val = e.target.value;
                                      setResourceDrafts((prev) => ({
                                        ...prev,
                                        [d.deviceId]: {
                                          agentIdsText: prev[d.deviceId]?.agentIdsText ?? "",
                                          threadIdsText: val,
                                          operateActions: prev[d.deviceId]?.operateActions ?? [],
                                        },
                                      }));
                                    }}
                                    className="rounded-2 border border-border-subtle bg-bg-secondary px-2 py-1 font-mono text-[11px] text-text-normal placeholder:text-text-faint outline-none focus:ring-1 focus:ring-[color:var(--lens-focus-halo)]"
                                  />
                                </div>
                                <div className="flex flex-wrap items-center justify-between gap-2">
                                  <div className="flex flex-wrap items-center gap-2.5">
                                    <span className="text-[11px] text-text-muted">Operate actions:</span>
                                    {OPERATE_ACTIONS.map(({ action, label }) => {
                                      const checked =
                                        resourceDrafts[d.deviceId]?.operateActions.includes(action) ?? false;
                                      return (
                                        <label key={action} className="flex items-center gap-1 text-[11px] text-text-normal">
                                          <input
                                            type="checkbox"
                                            aria-label={`${d.label} ${label} operate action`}
                                            checked={checked}
                                            disabled={updateGrants.isPending}
                                            onChange={(e) => {
                                              const isChecked = e.target.checked;
                                              setResourceDrafts((prev) => {
                                                const cur = prev[d.deviceId] ?? {
                                                  agentIdsText: "",
                                                  threadIdsText: "",
                                                  operateActions: [],
                                                };
                                                const nextActions = isChecked
                                                  ? [...new Set([...cur.operateActions, action])]
                                                  : cur.operateActions.filter((a) => a !== action);
                                                return {
                                                  ...prev,
                                                  [d.deviceId]: {
                                                    ...cur,
                                                    operateActions: nextActions,
                                                  },
                                                };
                                              });
                                            }}
                                          />
                                          {label}
                                        </label>
                                      );
                                    })}
                                  </div>
                                  <button
                                    type="button"
                                    aria-label={`Save resources for ${d.label}`}
                                    disabled={updateGrants.isPending}
                                    onClick={() => {
                                      void handleSaveResources(d);
                                    }}
                                    className="rounded-2 border border-border-subtle bg-[color:var(--lens-fill-active)] px-2.5 py-0.5 text-[11px] font-semibold text-text-normal hover:bg-bg-hover disabled:opacity-50"
                                  >
                                    Save grants
                                  </button>
                                </div>
                              </div>
                            )}
                          </div>
                        )}
                      </td>
                      <td className={cell}>
                        {active && (
                          <button
                            type="button"
                            aria-label={`Revoke ${d.label}`}
                            disabled={revokeDevice.isPending}
                            onClick={() => {
                              void handleRevoke(d);
                            }}
                            className="text-[12px] font-semibold text-[color:var(--lens-alert)] underline-offset-2 hover:underline disabled:opacity-50"
                          >
                            Revoke
                          </button>
                        )}
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        )}
      </div>

      <PairingModal
        open={pairModalOpen}
        onOpenChange={setPairModalOpen}
        issued={issuedEnrollment}
        error={pairError}
        pending={issueEnrollment.isPending}
      />
    </section>
  );
}
