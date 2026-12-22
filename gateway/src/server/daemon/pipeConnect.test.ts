// @vitest-environment node
import { EventEmitter } from "node:events";
import type net from "node:net";
import { describe, expect, it } from "vitest";

import {
  connectLocalIpcSocket,
  isRetryableWindowsPipeError,
  isWindowsNamedPipePath,
} from "./pipeConnect";

class FakeSocket extends EventEmitter {
  destroyed = false;
  destroy() {
    this.destroyed = true;
    return this;
  }
}

describe("connectLocalIpcSocket", () => {
  it("retries transient EBUSY/ENOENT on Windows named pipes until connected", async () => {
    const pipePath = "\\\\.\\pipe\\nexus-daemon-ipc-0123456789abcdef";
    expect(isWindowsNamedPipePath(pipePath)).toBe(true);
    expect(isRetryableWindowsPipeError(pipePath, Object.assign(new Error("busy"), { code: "EBUSY" }))).toBe(true);
    expect(isRetryableWindowsPipeError(pipePath, Object.assign(new Error("busy"), { code: "ENOENT" }))).toBe(true);
    expect(isRetryableWindowsPipeError(pipePath, Object.assign(new Error("denied"), { code: "EACCES" }))).toBe(false);

    let attempts = 0;
    const sock = await connectLocalIpcSocket(pipePath, {
      retryBudgetMs: 500,
      retryIntervalMs: 5,
      connectImpl: () => {
        attempts += 1;
        const fake = new FakeSocket();
        queueMicrotask(() => {
          if (attempts < 3) {
            fake.emit("error", Object.assign(new Error("pipe busy"), { code: attempts === 1 ? "EBUSY" : "ENOENT" }));
          } else {
            fake.emit("connect");
          }
        });
        return fake as unknown as net.Socket;
      },
    });
    expect(attempts).toBe(3);
    expect((sock as unknown as FakeSocket).destroyed).toBe(false);
  });

  it("never retries Unix domain socket paths on ENOENT or EBUSY", async () => {
    const unixPath = "/tmp/nexus-daemon-ipc.sock";
    expect(isWindowsNamedPipePath(unixPath)).toBe(false);
    let attempts = 0;
    await expect(
      connectLocalIpcSocket(unixPath, {
        retryBudgetMs: 500,
        retryIntervalMs: 5,
        connectImpl: () => {
          attempts += 1;
          const fake = new FakeSocket();
          queueMicrotask(() => {
            fake.emit("error", Object.assign(new Error("no socket"), { code: "ENOENT" }));
          });
          return fake as unknown as net.Socket;
        },
      }),
    ).rejects.toThrow("no socket");
    expect(attempts).toBe(1);
  });
});
