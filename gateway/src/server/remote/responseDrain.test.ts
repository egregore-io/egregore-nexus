import { EventEmitter } from "node:events";
import type { IncomingMessage } from "node:http";
import type { Socket } from "node:net";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { endAfterDrain, trackLensBackpressure } from "./responseDrain";

beforeEach(() => { vi.useFakeTimers(); });
afterEach(() => { vi.useRealTimers(); });

function fixture() {
  const release = vi.fn();
  const socket = Object.assign(new EventEmitter(), {
    destroyed: false,
    end: vi.fn(),
    destroy: vi.fn(() => {
      socket.destroyed = true;
      socket.emit("close");
    }),
  });
  endAfterDrain(socket as unknown as Socket, release);
  return { socket, release };
}

it("retains the slow stream until finish plus peer grace", () => {
  const { socket, release } = fixture();
  expect(socket.end).toHaveBeenCalledOnce();
  vi.advanceTimersByTime(35_000);
  expect(socket.destroy).not.toHaveBeenCalled();
  expect(release).not.toHaveBeenCalled();
  socket.emit("finish");
  vi.advanceTimersByTime(999);
  expect(socket.destroy).not.toHaveBeenCalled();
  vi.advanceTimersByTime(1);
  expect(socket.destroy).toHaveBeenCalledOnce();
  expect(release).toHaveBeenCalledOnce();
  expect(vi.getTimerCount()).toBe(0);
});

it("bounds unresponsive clients even without finish", () => {
  const { socket, release } = fixture();
  vi.advanceTimersByTime(120_000);
  expect(socket.destroy).toHaveBeenCalledOnce();
  expect(release).toHaveBeenCalledOnce();
});

it("cleans up errors and early disconnects without double release", () => {
  for (const reason of ["error", "close"]) {
    const { socket, release } = fixture();
    socket.emit(reason, new Error("reset"));
    socket.emit("close");
    expect(release).toHaveBeenCalledOnce();
  }
  expect(vi.getTimerCount()).toBe(0);
});

it("restores the normal desktop deadline after a paused body resumes", () => {
  const response = Object.assign(new EventEmitter(), { setTimeout: vi.fn() });
  trackLensBackpressure(response as unknown as IncomingMessage);
  expect(response.setTimeout).not.toHaveBeenCalled();
  response.emit("pause");
  response.emit("resume");
  expect(response.setTimeout.mock.calls).toEqual([[45_000], [15_000]]);
});
