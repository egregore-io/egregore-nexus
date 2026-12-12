// @vitest-environment node
import { EventEmitter } from "node:events";

import { afterEach, expect, it, vi } from "vitest";
import WebSocket from "ws";

import { monitorLensConnection } from "./lensConnection";
import { noteTunnelClose, type LensTunnelTrace } from "./lensTunnelTrace";

const connectionId = "0123456789abcdef".repeat(2);
const ping = JSON.stringify({ type: "ping", connectionId, extra: "https://fixture/?token=secret" });
const streamId = "01234567-0123-4567-89ab-0123456789ab";

function connect(device = "private-device", tunnel?: LensTunnelTrace) {
  const transport = new EventEmitter();
  const close = (code = 1006) => transport.emit("close", code, Buffer.from("secret reason"));
  const socket = Object.assign(transport, {
    readyState: WebSocket.OPEN, ping: vi.fn(), terminate: vi.fn(() => close()),
  });
  const note = monitorLensConnection(socket as unknown as WebSocket, device, tunnel);
  const send = (frame = ping, binary = false) => transport.emit("message", Buffer.from(frame), binary);
  return { socket, send, close, note };
}

afterEach(() => {
  vi.restoreAllMocks();
  vi.useRealTimers();
});

it("T-1300 joins first ping and eventual tunnel close without exposing payloads, device or reasons", () => {
  const info = vi.spyOn(console, "info").mockImplementation(() => {});
  const tunnel = { streamId };
  const { send, close, note } = connect("private-device", tunnel);
  send();
  send(ping.replace(connectionId, "e".repeat(32)));
  noteTunnelClose(tunnel, "tcp_buffer_overflow");
  note("browser_error");
  note("lens_close");
  close();
  expect(info).toHaveBeenCalledTimes(2);
  const open = JSON.parse(info.mock.calls[0]![0]);
  expect(open).toEqual({
    tag: "lens-connection", hop: "gateway", event: "open", at: expect.any(Number),
    connectionId, streamId, deviceTag: expect.stringMatching(/^[a-f0-9]{32}$/),
  });
  expect(JSON.parse(info.mock.calls[1]![0])).toEqual({
    ...open, event: "close", at: expect.any(Number), code: 1006,
    cause: "browser_error", tunnelReason: "tcp_buffer_overflow",
  });
  for (const device of ["private-device", "other-device"]) {
    const next = connect(device);
    next.send();
    next.close(1000);
    const record = JSON.parse(info.mock.calls.at(-1)![0]);
    expect(record.deviceTag === open.deviceTag).toBe(device === "private-device");
    expect(record).toMatchObject({ code: 1000, cause: "browser_close" });
  }
});

it("T-1300 ignores binary, oversized, invalid and late trace IDs", () => {
  const info = vi.spyOn(console, "info").mockImplementation(() => {});
  for (const frame of [
    ping.replace("ping", "invoke"), ping.replace(connectionId, connectionId.toUpperCase()),
    ping.replace(connectionId, "0"), ping.slice(0, -1), ping.padEnd(1025), '{"type":"ping"}',
  ]) {
    const { send, close } = connect();
    send(frame);
    send();
    close();
  }
  const { send, close } = connect();
  send(ping, true);
  close();
  expect(info).not.toHaveBeenCalled();
});

it("T-1300 reports heartbeat timeout only after two unanswered probes, even with a failing log sink", () => {
  vi.useFakeTimers();
  const info = vi.spyOn(console, "info").mockImplementation(() => {});
  info.mockImplementationOnce(() => { throw Error("unavailable"); });
  const { socket, send } = connect();
  send(ping.padEnd(1024));
  vi.advanceTimersByTime(40_000);
  socket.emit("pong", Buffer.from("lens"));
  vi.advanceTimersByTime(40_000);
  expect(socket.ping).toHaveBeenCalledTimes(4);
  expect(socket.terminate).not.toHaveBeenCalled();
  vi.advanceTimersByTime(20_000);
  expect(socket.terminate).toHaveBeenCalledOnce();
  expect(JSON.parse(info.mock.calls.at(-1)![0])).toMatchObject({
    event: "close", connectionId, cause: "heartbeat_timeout", code: 1006,
  });
  expect(vi.getTimerCount()).toBe(0);
});
