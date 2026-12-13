import type { DevicePrincipal } from "../api/http";

export const DEFAULT_HUB_IDLE_TIMEOUT_MS = 15 * 60_000;

export type RemoteDeviceCloseFn = (code: number, reason: string) => void;

export interface DeviceSessionRegistrationOptions {
  sessionId?: string;
  expiresAt?: number;
  idleTimeoutMs?: number;
  onGrantsUpdated?: (nextPrincipal: DevicePrincipal) => void;
  now?: () => number;
}

export type DeviceSessionUnregister = (() => void) & {
  touchActivity: () => void;
};

interface TrackedConnection {
  deviceId: string;
  sessionId?: string;
  close: RemoteDeviceCloseFn;
  onGrantsUpdated?: (nextPrincipal: DevicePrincipal) => void;
  expiresAt?: number;
  idleTimeoutMs: number;
  now: () => number;
  expiryTimer?: ReturnType<typeof setTimeout>;
  idleTimer?: ReturnType<typeof setTimeout>;
  removed: boolean;
}

function unrefTimer(timer: ReturnType<typeof setTimeout>): ReturnType<typeof setTimeout> {
  if (typeof (timer as { unref?: () => void }).unref === "function") {
    (timer as { unref: () => void }).unref();
  }
  return timer;
}

/**
 * In-memory teardown registry for live remote-device WebSocket and SSE connections.
 * Never tracks local operator/human sockets or PeerLinkManager node-to-node links.
 */
export class DeviceSessionHub {
  private readonly connectionsByDevice = new Map<string, Set<TrackedConnection>>();

  register(
    deviceId: string,
    close: RemoteDeviceCloseFn,
    sessionIdOrOptions?: string | DeviceSessionRegistrationOptions,
  ): DeviceSessionUnregister {
    const opts: DeviceSessionRegistrationOptions =
      typeof sessionIdOrOptions === "string"
        ? { sessionId: sessionIdOrOptions }
        : (sessionIdOrOptions ?? {});
    const now = opts.now ?? Date.now;
    const idleTimeoutMs = opts.idleTimeoutMs ?? DEFAULT_HUB_IDLE_TIMEOUT_MS;

    const entry: TrackedConnection = {
      deviceId,
      sessionId: opts.sessionId,
      close,
      onGrantsUpdated: opts.onGrantsUpdated,
      expiresAt: opts.expiresAt,
      idleTimeoutMs,
      now,
      removed: false,
    };

    let bucket = this.connectionsByDevice.get(deviceId);
    if (!bucket) {
      bucket = new Set();
      this.connectionsByDevice.set(deviceId, bucket);
    }
    bucket.add(entry);

    const removeAndClear = () => {
      if (entry.removed) return false;
      entry.removed = true;
      if (entry.expiryTimer) {
        clearTimeout(entry.expiryTimer);
        entry.expiryTimer = undefined;
      }
      if (entry.idleTimer) {
        clearTimeout(entry.idleTimer);
        entry.idleTimer = undefined;
      }
      const current = this.connectionsByDevice.get(deviceId);
      if (current) {
        current.delete(entry);
        if (current.size === 0) {
          this.connectionsByDevice.delete(deviceId);
        }
      }
      return true;
    };

    const triggerClose = (code: number, reason: string) => {
      if (!removeAndClear()) return;
      try {
        entry.close(code, reason);
      } catch {
        // Best-effort close on already-terminated transports.
      }
    };

    const scheduleIdle = () => {
      if (entry.removed || !Number.isFinite(entry.idleTimeoutMs) || entry.idleTimeoutMs <= 0) {
        return;
      }
      if (entry.idleTimer) clearTimeout(entry.idleTimer);
      const delay = Math.min(entry.idleTimeoutMs, 2_147_483_647);
      entry.idleTimer = unrefTimer(
        setTimeout(() => {
          triggerClose(4403, "device_session_idle_timeout");
        }, delay),
      );
    };

    if (entry.expiresAt !== undefined && Number.isFinite(entry.expiresAt)) {
      const remaining = Math.max(0, entry.expiresAt - entry.now());
      const delay = Math.min(remaining, 2_147_483_647);
      entry.expiryTimer = unrefTimer(
        setTimeout(() => {
          triggerClose(4403, "device_session_expired");
        }, delay),
      );
    }
    scheduleIdle();

    const unregister = (() => {
      removeAndClear();
    }) as DeviceSessionUnregister;
    unregister.touchActivity = () => {
      scheduleIdle();
    };
    return unregister;
  }

  notifyGrantsUpdated(deviceId: string, nextPrincipal: DevicePrincipal): number {
    const bucket = this.connectionsByDevice.get(deviceId);
    if (!bucket || bucket.size === 0) return 0;
    const entries = [...bucket];
    let notified = 0;
    for (const entry of entries) {
      if (entry.removed || !entry.onGrantsUpdated) continue;
      notified += 1;
      try {
        entry.onGrantsUpdated(nextPrincipal);
      } catch {
        // Best-effort live grant notification.
      }
    }
    return notified;
  }

  closeDevice(deviceId: string, reason = "device_revoked"): number {
    const bucket = this.connectionsByDevice.get(deviceId);
    if (!bucket || bucket.size === 0) return 0;
    const entries = [...bucket];
    this.connectionsByDevice.delete(deviceId);
    for (const entry of entries) {
      entry.removed = true;
      if (entry.expiryTimer) {
        clearTimeout(entry.expiryTimer);
        entry.expiryTimer = undefined;
      }
      if (entry.idleTimer) {
        clearTimeout(entry.idleTimer);
        entry.idleTimer = undefined;
      }
      try {
        entry.close(4403, reason);
      } catch {
        // Best-effort close on already-terminated transports.
      }
    }
    return entries.length;
  }

  closeSession(deviceId: string, sessionId: string, reason = "session_revoked"): number {
    const bucket = this.connectionsByDevice.get(deviceId);
    if (!bucket || bucket.size === 0) return 0;
    let closed = 0;
    for (const entry of [...bucket]) {
      if (entry.sessionId !== sessionId) continue;
      bucket.delete(entry);
      entry.removed = true;
      if (entry.expiryTimer) {
        clearTimeout(entry.expiryTimer);
        entry.expiryTimer = undefined;
      }
      if (entry.idleTimer) {
        clearTimeout(entry.idleTimer);
        entry.idleTimer = undefined;
      }
      closed += 1;
      try {
        entry.close(4403, reason);
      } catch {
        // Best-effort close on already-terminated transports.
      }
    }
    if (bucket.size === 0) {
      this.connectionsByDevice.delete(deviceId);
    }
    return closed;
  }

  closeAllRemoteDevices(reason = "remote_access_disabled"): number {
    const allDevices = [...this.connectionsByDevice.keys()];
    let closed = 0;
    for (const deviceId of allDevices) {
      closed += this.closeDevice(deviceId, reason);
    }
    return closed;
  }

  activeCount(deviceId?: string): number {
    if (deviceId !== undefined) {
      return this.connectionsByDevice.get(deviceId)?.size ?? 0;
    }
    let total = 0;
    for (const bucket of this.connectionsByDevice.values()) {
      total += bucket.size;
    }
    return total;
  }
}

export const sharedDeviceSessionHub = new DeviceSessionHub();
