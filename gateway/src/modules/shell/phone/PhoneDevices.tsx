// Phone Devices tab: view, approve and revoke only. Remote access settings and per-agent /
// per-thread limits stay on the computer. Same data and mutations as the desktop Admin section
// (`useDevicesOverview`, `useApproveEnrollment`, `useRefuseEnrollment`, `useRevokeDevice`,
// `useIssueEnrollment` and its PairingModal).
//
// The devices query runs for an owner session (owner passkey on the phone, or the local operator).
// A scoped device key never sends it: the Gateway refuses `/api/v1/devices` for device keys.
import { useEffect, useState } from "react";
import * as Dialog from "@radix-ui/react-dialog";
import { useQueryClient } from "@tanstack/react-query";
import { useNavigate } from "@tanstack/react-router";
import { Check, Eye, Laptop, MessageSquare, Plus, Radio, ShieldCheck, Smartphone, Zap } from "lucide-react";

import { logoutDeviceSession, notifyAuthRevoked } from "@app/deviceAuth";
import { useCurrentIdentity } from "@app/identity";
import {
  PairingModal,
  errorMessageOf,
  formatLastSeen,
} from "@modules/pane/DevicesRemoteAccessSection";
import {
  useApproveEnrollment,
  useDevicesOverview,
  useIssueEnrollment,
  useRefuseEnrollment,
  useRevokeDevice,
} from "@modules/pane/liveData";
import { GatewayRequestError } from "@modules/pane/remoteMember";
import type { DeviceScope, IssuedEnrollmentDto, OwnerDeviceRecordDto } from "@shared/readView";
import { Button, PresenceDot, cn } from "@shared/ui";

import { PHONE_BUTTON, PHONE_DANGER_BUTTON, PhoneScreenHeader, PhoneSectionLabel } from "./PhoneParts";

const SCOPES: Array<{ scope: DeviceScope; label: string; Icon: typeof Eye }> = [
  { scope: "read", label: "See agents", Icon: Eye },
  { scope: "message", label: "Message agents", Icon: MessageSquare },
  { scope: "operate", label: "Operate", Icon: Zap },
];

const CARRIER_LABEL: Record<string, string> = {
  relay: "through the relay",
  direct: "direct",
  proxy: "through a proxy",
};

function DeviceIcon({ kind }: { kind: OwnerDeviceRecordDto["deviceKind"] | null }) {
  const Icon = kind === "phone" ? Smartphone : Laptop;
  return (
    <span className="grid h-10 w-10 shrink-0 place-items-center rounded-btn border border-border-subtle bg-bg-tertiary text-text-muted">
      <Icon aria-hidden="true" size={20} strokeWidth={1.6} />
    </span>
  );
}

function Card({ children, className }: { children: React.ReactNode; className?: string }) {
  return (
    <div className={cn("mx-4 overflow-hidden rounded-btn border border-border-subtle bg-bg-secondary", className)}>
      {children}
    </div>
  );
}

/** Owner sessions may manage devices; scoped device keys may not. */
export function useCanManageDevices(): { ready: boolean; allowed: boolean; ownDeviceId?: string } {
  const identity = useCurrentIdentity().data;
  if (!identity) return { ready: false, allowed: false };
  const owner = identity.role === "owner";
  const ownDeviceId = owner && identity.principalId?.startsWith("owner:")
    ? identity.principalId.slice("owner:".length)
    : undefined;
  return { ready: true, allowed: owner || !identity.devicePrincipal, ...(ownDeviceId ? { ownDeviceId } : {}) };
}

function DeviceSheet({
  device,
  onClose,
}: {
  device: OwnerDeviceRecordDto | null;
  onClose: () => void;
}) {
  const revoke = useRevokeDevice();
  const [confirming, setConfirming] = useState(false);
  const [error, setError] = useState<string | null>(null);

  async function handleRevoke() {
    if (!device) return;
    setError(null);
    try {
      await revoke.mutateAsync({ deviceId: device.deviceId });
      setConfirming(false);
      onClose();
    } catch (err) {
      setError(errorMessageOf(err, "Failed to revoke device."));
    }
  }

  return (
    <Dialog.Root open={Boolean(device)} onOpenChange={(open) => { if (!open) { setConfirming(false); onClose(); } }}>
      <Dialog.Portal>
        <Dialog.Overlay className="fixed inset-0 z-[400] bg-[color:var(--lens-scrim)]" />
        {device && (confirming ? (
          <Dialog.Content
            role="alertdialog"
            aria-describedby="phone-revoke-desc"
            className="fixed left-1/2 top-1/2 z-[400] w-[calc(100vw-2.5rem)] max-w-[360px] -translate-x-1/2 -translate-y-1/2 rounded-btn border border-border-subtle bg-bg-secondary p-5 outline-none"
          >
            <Dialog.Title className="text-[17px] font-semibold text-text-normal">Revoke {device.label}?</Dialog.Title>
            <p id="phone-revoke-desc" className="mt-2 text-[14px] text-text-muted">
              It signs out at once and can't reach your agents. Pair it again to bring it back.
            </p>
            {error && <p role="alert" className="mt-2 text-[13px] text-[color:var(--lens-alert)]">{error}</p>}
            <div className="mt-4 flex gap-2">
              <Button className={cn(PHONE_BUTTON, "flex-1")} onClick={() => setConfirming(false)}>Cancel</Button>
              <button type="button" className={cn(PHONE_DANGER_BUTTON, "flex-1")}
                disabled={revoke.isPending}
                onClick={() => { void handleRevoke(); }}
              >
                Revoke
              </button>
            </div>
          </Dialog.Content>
        ) : (
          <Dialog.Content
            aria-describedby="phone-device-desc"
            className="fixed inset-x-0 bottom-0 z-[400] rounded-t-[18px] border-t border-border-subtle bg-bg-secondary px-4 pb-[max(16px,env(safe-area-inset-bottom))] pt-3 outline-none"
          >
            <div aria-hidden="true" className="mx-auto mb-3 h-1 w-10 rounded-full bg-white/20" />
            <div className="flex items-center gap-3">
              <DeviceIcon kind={device.deviceKind} />
              <div className="min-w-0">
                <Dialog.Title className="truncate text-[18px] font-semibold text-text-normal">{device.label}</Dialog.Title>
                <p id="phone-device-desc" className="text-[13px] text-text-muted">
                  {device.authKind === "webauthn_es256" ? "passkey" : "device key"} · {device.lastSeenAt ? `seen ${formatLastSeen(device.lastSeenAt)}` : "not seen yet"}
                </p>
              </div>
            </div>
            <ul aria-label="What it can do" className="mt-3">
              {SCOPES.map(({ scope, label, Icon }) => {
                const on = device.scopes.includes(scope);
                return (
                  <li key={scope} className="flex min-h-[52px] items-center gap-3 border-b border-border-subtle text-[15px]">
                    <Icon aria-hidden="true" size={18} className={on ? "text-text-normal" : "text-text-faint"} />
                    <span className={cn("flex-1", on ? "text-text-normal" : "text-text-faint")}>{label}</span>
                    <span className={cn("text-[13px]", on ? "text-text-normal" : "text-text-faint")}>{on ? "On" : "Off"}</span>
                  </li>
                );
              })}
            </ul>
            <button type="button" className={cn(PHONE_DANGER_BUTTON, "mt-4 w-full")}
              onClick={() => setConfirming(true)}
            >
              Revoke
            </button>
          </Dialog.Content>
        ))}
      </Dialog.Portal>
    </Dialog.Root>
  );
}

export function PhoneDevices() {
  const access = useCanManageDevices();
  const overviewQuery = useDevicesOverview(access.ready && access.allowed);
  const approve = useApproveEnrollment();
  const refuse = useRefuseEnrollment();
  const issue = useIssueEnrollment();
  const navigate = useNavigate();
  const queryClient = useQueryClient();

  const [selected, setSelected] = useState<OwnerDeviceRecordDto | null>(null);
  const [pairOpen, setPairOpen] = useState(false);
  const [issued, setIssued] = useState<IssuedEnrollmentDto | null>(null);
  const [pairError, setPairError] = useState<string | null>(null);
  const [actionError, setActionError] = useState<string | null>(null);

  // The Gateway ends every device session, this phone's owner session included, when any device
  // is revoked (it bumps the node policy revision). Send the owner back to sign in rather than
  // leave a stale list on screen.
  const sessionGone = overviewQuery.error instanceof GatewayRequestError && overviewQuery.error.status === 401;
  useEffect(() => {
    if (sessionGone) notifyAuthRevoked("device_revoked");
  }, [sessionGone]);

  async function handleSignOut() {
    await logoutDeviceSession().catch(() => undefined);
    queryClient.clear();
    void navigate({ to: "/login", search: { mode: "device" } as never });
  }

  async function handlePair() {
    setPairError(null);
    setIssued(null);
    setPairOpen(true);
    try {
      setIssued(await issue.mutateAsync({}));
    } catch (err) {
      setPairError(errorMessageOf(err, "Failed to issue pairing code."));
    }
  }

  if (!access.ready) {
    // Identity not resolved yet: show nothing owner-only, not even a cached list.
    return (
      <section aria-label="Devices" className="flex min-h-0 flex-1 flex-col">
        <PhoneScreenHeader title="Devices" />
      </section>
    );
  }

  if (!access.allowed) {
    return (
      <section aria-label="Devices" className="flex min-h-0 flex-1 flex-col">
        <PhoneScreenHeader title="Devices" />
        <p className="px-6 pt-10 text-center text-[14px] text-text-muted">
          Device management needs the owner passkey. Sign in with it to see and manage devices.
        </p>
        <div className="mx-4 mt-6">
          <Button className={cn(PHONE_BUTTON, "w-full")} onClick={() => { void handleSignOut(); }}>
            Sign out
          </Button>
        </div>
      </section>
    );
  }

  const overview = overviewQuery.data;
  const devices = overview?.devices ?? [];
  const thisPhone = access.ownDeviceId ? devices.find((d) => d.deviceId === access.ownDeviceId) : undefined;
  const paired = devices.filter((d) => d.status === "active" && d !== thisPhone);
  const removed = devices.filter((d) => d.status === "revoked" && d !== thisPhone);
  const waiting = (overview?.enrollments ?? []).filter((e) => e.status === "claimed");
  const ra = overview?.remoteAccess;

  return (
    <section aria-label="Devices" className="flex min-h-0 flex-1 flex-col">
      <PhoneScreenHeader title="Devices" />
      <div className="min-h-0 flex-1 overflow-y-auto pb-6 lens-scroll">
        {overviewQuery.error && !overviewQuery.data && (
          <p role="alert" className="mx-4 mt-4 text-[13px] text-[color:var(--lens-alert)]">
            {errorMessageOf(overviewQuery.error, "Could not load devices.")}
          </p>
        )}
        {ra && (
          <Card className="mt-4">
            <div className="flex min-h-[64px] items-center gap-3 px-4 py-3">
              <span className="grid h-10 w-10 place-items-center rounded-btn bg-bg-tertiary text-text-muted">
                <Radio aria-hidden="true" size={20} strokeWidth={1.6} />
              </span>
              <div className="min-w-0">
                <p className="text-[16px] font-semibold text-text-normal">Remote access</p>
                <p className="flex items-center gap-1.5 text-[14px] text-text-muted">
                  <PresenceDot presence={ra.enabled ? "online" : "offline"} />
                  {ra.enabled ? `On · ${CARRIER_LABEL[ra.carrierMode] ?? ra.carrierMode}` : "Off"}
                </p>
              </div>
            </div>
          </Card>
        )}

        {thisPhone && (
          <div role="region" aria-label="This phone">
            <PhoneSectionLabel>This phone</PhoneSectionLabel>
            <Card>
              <div className="flex min-h-[64px] items-center gap-3 px-4 py-3">
                <DeviceIcon kind={thisPhone.deviceKind} />
                <div className="min-w-0 flex-1">
                  <p className="truncate text-[16px] font-semibold text-text-normal">{thisPhone.label}</p>
                  <p className="flex min-w-0 items-center gap-1.5 whitespace-nowrap text-[14px] text-text-muted">
                    <ShieldCheck aria-hidden="true" size={14} className="shrink-0 text-online" />
                    <span className="truncate">Owner · passkey</span>
                  </p>
                </div>
                <Button className={cn(PHONE_BUTTON, "px-4")} onClick={() => { void handleSignOut(); }}>
                  Sign out
                </Button>
              </div>
            </Card>
          </div>
        )}

        {waiting.length > 0 && (
          <>
            <PhoneSectionLabel count={waiting.length}>Waiting for you</PhoneSectionLabel>
            <ul aria-label="Waiting for you" className="flex flex-col gap-2">
              {waiting.map((e) => (
                <li key={e.enrollmentId}>
                  <Card>
                    <div className="flex items-center gap-3 px-4 pt-3">
                      <DeviceIcon kind={e.deviceKind} />
                      <div className="min-w-0 flex-1">
                        <p className="truncate text-[16px] font-semibold text-text-normal">{e.label ?? "New device"}</p>
                        <p className="text-[13px] text-text-muted">Asked {formatLastSeen(e.claimedAt)}</p>
                      </div>
                      <span aria-label="Confirmation code" className="font-mono text-[20px] font-semibold tracking-[0.12em] text-text-normal">
                        {e.confirmationCode}
                      </span>
                    </div>
                    <div className="flex gap-2 p-3">
                      <button type="button" className={cn(PHONE_DANGER_BUTTON, "flex-1")}
                        disabled={refuse.isPending}
                        onClick={() => {
                          setActionError(null);
                          refuse.mutate({ enrollmentId: e.enrollmentId }, {
                            onError: (err) => setActionError(errorMessageOf(err, "Failed to refuse device.")),
                          });
                        }}
                      >
                        Refuse
                      </button>
                      <Button
                        className={cn(PHONE_BUTTON, "flex-1")}
                        disabled={approve.isPending}
                        onClick={() => {
                          setActionError(null);
                          approve.mutate({ enrollmentId: e.enrollmentId, confirmationCode: e.confirmationCode }, {
                            onError: (err) => setActionError(errorMessageOf(err, "Failed to approve device.")),
                          });
                        }}
                      >
                        <Check aria-hidden="true" size={16} />
                        Approve
                      </Button>
                    </div>
                  </Card>
                </li>
              ))}
            </ul>
          </>
        )}
        {actionError && <p role="alert" className="mx-4 mt-2 text-[13px] text-[color:var(--lens-alert)]">{actionError}</p>}

        {paired.length > 0 && (
          <>
            <PhoneSectionLabel count={paired.length}>Paired</PhoneSectionLabel>
            <Card>
              <ul aria-label="Paired devices">
                {paired.map((d) => (
                  <li key={d.deviceId} className="border-b border-border-subtle last:border-b-0">
                    <button
                      type="button"
                      aria-label={`${d.label}, seen ${formatLastSeen(d.lastSeenAt)}`}
                      onClick={() => setSelected(d)}
                      className="flex min-h-[64px] w-full items-center gap-3 px-4 py-3 text-left outline-none active:bg-white/[0.04]"
                    >
                      <DeviceIcon kind={d.deviceKind} />
                      <span className="min-w-0 flex-1">
                        <span className="block truncate text-[16px] font-semibold text-text-normal">{d.label}</span>
                        <span className="flex items-center gap-1.5 text-[13px] text-text-muted">
                          {SCOPES.map(({ scope, Icon }) => (
                            <Icon
                              key={scope}
                              aria-hidden="true"
                              size={14}
                              className={d.scopes.includes(scope) ? "text-text-muted" : "text-text-faint opacity-40"}
                            />
                          ))}
                          <span>· {formatLastSeen(d.lastSeenAt)}</span>
                        </span>
                      </span>
                    </button>
                  </li>
                ))}
              </ul>
            </Card>
          </>
        )}

        {removed.length > 0 && (
          <>
            <PhoneSectionLabel count={removed.length}>Removed</PhoneSectionLabel>
            <Card>
              <ul aria-label="Removed devices">
                {removed.map((d) => (
                  <li key={d.deviceId} className="flex min-h-[52px] items-center gap-3 border-b border-border-subtle px-4 text-[15px] text-text-faint last:border-b-0">
                    {d.label}
                  </li>
                ))}
              </ul>
            </Card>
          </>
        )}

        {overview && (
          <div className="mx-4 mt-4">
            <Button className={cn(PHONE_BUTTON, "h-12 w-full text-[16px]")} onClick={() => { void handlePair(); }}>
              <Plus aria-hidden="true" size={18} />
              Pair a device
            </Button>
          </div>
        )}
      </div>

      <DeviceSheet device={selected} onClose={() => setSelected(null)} />
      <PairingModal
        open={pairOpen}
        onOpenChange={setPairOpen}
        issued={issued}
        error={pairError}
        pending={issue.isPending}
      />
    </section>
  );
}

/** Pending enrollments waiting for the owner (the Devices tab badge). */
export function useWaitingDeviceCount(): number {
  const access = useCanManageDevices();
  const allowed = access.ready && access.allowed;
  const overview = useDevicesOverview(allowed);
  // Never count from a cached owner list before (or without) verified owner access.
  if (!allowed) return 0;
  return (overview.data?.enrollments ?? []).filter((e) => e.status === "claimed").length;
}

