import WebSocket from "ws";

const probe = Buffer.from("lens");

// Control frames stay on this hop. Browsers answer them natively even when
// JavaScript timers are throttled. They must never count as owner activity.
export function startLensHeartbeat(socket: WebSocket, onTimeout?: () => void) {
  let unanswered = 0;
  const onPong = (data: Buffer) => {
    if (data.equals(probe)) unanswered = 0;
  };
  const timer = setInterval(() => {
    if (socket.readyState !== WebSocket.OPEN) return;
    if (unanswered >= 2) {
      onTimeout?.();
      socket.terminate();
      return;
    }
    unanswered++;
    socket.ping(probe);
  }, 20_000);
  timer.unref();
  socket.on("pong", onPong);
  socket.once("close", () => {
    clearInterval(timer);
    socket.off("pong", onPong);
  });
}
