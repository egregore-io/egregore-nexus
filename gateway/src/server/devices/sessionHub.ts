export type RemoteDeviceCloseFn = (code: number, reason: string) => void;

interface TrackedConnection {
  deviceId: string;
  sessionId?: string;
  close: RemoteDeviceCloseFn;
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
    sessionId?: string,
  ): () => void {
    const entry: TrackedConnection = { deviceId, sessionId, close };
    let bucket = this.connectionsByDevice.get(deviceId);
    if (!bucket) {
      bucket = new Set();
      this.connectionsByDevice.set(deviceId, bucket);
    }
    bucket.add(entry);

    let removed = false;
    return () => {
      if (removed) return;
      removed = true;
      const current = this.connectionsByDevice.get(deviceId);
      if (!current) return;
      current.delete(entry);
      if (current.size === 0) {
        this.connectionsByDevice.delete(deviceId);
      }
    };
  }

  closeDevice(deviceId: string, reason = "device_revoked"): number {
    const bucket = this.connectionsByDevice.get(deviceId);
    if (!bucket || bucket.size === 0) return 0;
    const entries = [...bucket];
    this.connectionsByDevice.delete(deviceId);
    for (const entry of entries) {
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
