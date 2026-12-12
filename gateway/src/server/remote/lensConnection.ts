import { createHmac, randomBytes } from "node:crypto";

import type WebSocket from "ws";

import { startLensHeartbeat } from "./lensHeartbeat";
import type { LensTunnelTrace } from "./lensTunnelTrace";

// Allow reconnects to be correlated only within this Gateway process.
const deviceKey = randomBytes(32);
export type LensCloseCause = "heartbeat_timeout" | "browser_error" | "owner_ended" | "lens_error" |
  "lens_close" | "slow_client" | "lens_busy" | "forward_error";

export function monitorLensConnection(socket: WebSocket, deviceId: string, tunnel?: LensTunnelTrace) {
  let cause: LensCloseCause | undefined;
  const note = (why: LensCloseCause) => { cause ??= why; };
  startLensHeartbeat(socket, () => note("heartbeat_timeout"));

  // Only the initial, bounded text ping opts into tracing. Leave subsequent
  // traffic (especially invoke payloads) entirely to the bridge.
  socket.once("message", (data, binary) => {
    if (binary || !Buffer.isBuffer(data) || data.length > 1024) return;
    const frame = data.toString();
    if (!/^\s*\{\s*"type"\s*:\s*"ping"\s*,/.test(frame)) return;
    try {
      const { type, connectionId } = JSON.parse(frame);
      if (type !== "ping" || typeof connectionId !== "string" || !/^[a-f0-9]{32}$/.test(connectionId)) return;
      const deviceTag = createHmac("sha256", deviceKey).update(deviceId).digest("hex").slice(0, 32);
      const fields = { tag: "lens-connection", hop: "gateway", connectionId, deviceTag, streamId: tunnel?.streamId };
      socket.once("close", (code) => {
        try {
          console.info(JSON.stringify({
            ...fields, event: "close", at: Date.now(), code,
            cause: cause ?? "browser_close", tunnelReason: tunnel?.reason,
          }));
        } catch {
          // A broken log sink must not interrupt teardown.
        }
      });
      console.info(JSON.stringify({ ...fields, event: "open", at: Date.now() }));
    } catch {
      // Invalid pings and diagnostic failures must not change forwarding.
    }
  });
  return note;
}
