import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { TcpWriteWindow } from "./tcpWriteWindow";
import { TCP_WRITE_WINDOW as windowSize } from "./tunnelProtocol";

describe("T-1300 blind TCP write credit", () => {
  beforeEach(() => { vi.useFakeTimers(); });
  afterEach(() => { vi.useRealTimers(); });

  it("only releases confirmed bytes in order across windows", () => {
    const received: Buffer[] = [];
    const done = vi.fn();
    const writer = new TcpWriteWindow(chunk => received.push(chunk), () => true, vi.fn());
    const input = Buffer.concat([Buffer.alloc(windowSize, 1), Buffer.alloc(windowSize, 2), Buffer.from("end")]);
    writer.write(input, done);
    for (const invalid of [0, -1, 1.5, NaN, windowSize + 1]) writer.acknowledge(invalid);
    expect(Buffer.concat(received).length).toBe(windowSize);
    writer.acknowledge(windowSize);
    writer.acknowledge(windowSize);
    writer.acknowledge(30);
    expect(Buffer.concat(received).length).toBe(2 * windowSize);
    expect(done).not.toHaveBeenCalled();
    writer.acknowledge(windowSize + 3);
    expect(Buffer.concat(received).equals(input)).toBe(true);
    expect(done).toHaveBeenCalledTimes(1);
    expect(vi.getTimerCount()).toBe(0);
  });

  it("waits for carrier capacity even with credit", () => {
    const send = vi.fn(), done = vi.fn();
    let ready = false;
    const writer = new TcpWriteWindow(send, () => ready, vi.fn());
    writer.write(Buffer.from("data"), done);
    vi.advanceTimersByTime(500);
    expect(send).not.toHaveBeenCalled();
    ready = true;
    vi.advanceTimersByTime(20);
    expect(send).toHaveBeenCalledOnce();
    expect(done).toHaveBeenCalledOnce();
    expect(vi.getTimerCount()).toBe(0);
  });

  it("times out a stuck reader and releases a pending write only once", () => {
    const send = vi.fn(), done = vi.fn();
    const stalled = vi.fn(() => writer.cancel());
    const writer: TcpWriteWindow = new TcpWriteWindow(send, () => true, stalled);
    writer.write(Buffer.alloc(windowSize + 1), done);
    const calls = send.mock.calls.length;
    vi.advanceTimersByTime(29_999);
    expect(stalled).not.toHaveBeenCalled();
    vi.advanceTimersByTime(1);
    expect(stalled).toHaveBeenCalledOnce();
    writer.cancel();
    writer.acknowledge(windowSize);
    expect(done).toHaveBeenCalledOnce();
    expect(send).toHaveBeenCalledTimes(calls);
    expect(vi.getTimerCount()).toBe(0);
  });
});
