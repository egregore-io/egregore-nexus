import type { IncomingMessage } from "node:http";
import type { Socket } from "node:net";

// Node can finish its HTTP keep-alive period while the relay still holds
// ciphertext for a slow reader. Keep that socket charged to its tunnel slot
// until close, including while the TCP send queue drains.
export function endAfterDrain(socket: Socket, release: () => void): void {
  if (socket.destroyed) {
    release();
    return;
  }
  const destroy = () => { socket.destroy(); };
  let timer = setTimeout(destroy, 120_000);
  timer.unref();
  socket.once("error", destroy);
  socket.once("close", () => {
    clearTimeout(timer);
    socket.off("error", destroy);
    release();
  });
  socket.once("finish", () => {
    // Only now is it safe to start the short peer-FIN grace period.
    clearTimeout(timer);
    if (socket.destroyed) return;
    timer = setTimeout(destroy, 1_000);
    timer.unref();
  });
  socket.end();
}

// Readable.toWeb pauses the Unix response when downstream credit is used up.
// The normal 15s desktop read timer must not expire before the tunnel's 30s
// no-credit deadline. Retain a finite fallback even if cancellation is lost.
export function trackLensBackpressure(response: IncomingMessage): void {
  response.on("pause", () => { response.setTimeout(45_000); });
  response.on("resume", () => { response.setTimeout(15_000); });
}
