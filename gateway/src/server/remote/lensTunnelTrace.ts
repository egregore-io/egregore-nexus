import { currentSocketLocality, type SocketLocalityContext } from "../auth/requestIdentity";

// Join a node-side upgrade to the carrier's random stream id without
// forwarding any identifiers or inspecting the relay's encrypted data.
export type LensTunnelTrace = { streamId: string; reason?: string };
const streams = new WeakMap<SocketLocalityContext, LensTunnelTrace>();

export function trackTunnelTrace(locality: SocketLocalityContext, streamId: string) {
  if (!/^[\da-f]{8}-(?:[\da-f]{4}-){3}[\da-f]{12}$/.test(streamId)) return;
  const trace = { streamId };
  streams.set(locality, trace);
  return trace;
}

export function currentLensTunnelTrace() {
  const locality = currentSocketLocality();
  return locality && streams.get(locality);
}

export function noteTunnelClose(trace: LensTunnelTrace | undefined, reason?: string) {
  if (!trace || trace.reason) return;
  // No untrusted WebSocket close strings or transport diagnostics.
  trace.reason = reason && [
    "client_closed", "client_socket_error", "tcp_buffer_overflow", "tcp_outbound_overflow",
    "tunnel_unavailable", "stream_buffer_overflow", "tls_socket_error", "tls_socket_closed",
    "upstream_end", "tunnel_closed", "relay_closed", "tcp_write_stalled",
  ].includes(reason) ? reason : "other";
}
