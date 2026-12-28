// @vitest-environment node
import { EventEmitter } from "node:events";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const { connect } = vi.hoisted(() => ({ connect: vi.fn() }));
vi.mock("node:net", async (original) => ({
  ...(await original<typeof import("node:net")>()),
  createConnection: connect,
}));

import { createHookDecisionsClient } from "./hookDecisionsClient.mjs";

const PIPE = "\\\\.\\pipe\\nexus-hook-decisions-0123456789abcdef";

class FakeSocket extends EventEmitter {
  destroyed = false;
  constructor(readonly answer: (line: string) => unknown) {
    super();
  }
  write(line: string) {
    const answer = this.answer(line);
    queueMicrotask(() => this.emit("data", Buffer.from(`${JSON.stringify(answer)}\n`)));
    return true;
  }
  destroy() {
    this.destroyed = true;
    return this;
  }
}

function refused(code: string) {
  const socket = new FakeSocket(() => ({}));
  queueMicrotask(() => socket.emit("error", Object.assign(new Error(code), { code })));
  return socket;
}

function serving(items: unknown[], seen: string[] = []) {
  const socket = new FakeSocket((line) => {
    seen.push(line);
    return { items };
  });
  queueMicrotask(() => socket.emit("connect"));
  return socket;
}

describe("hook decisions service address", () => {
  let home: string;

  const publish = async (socketPath: string) => {
    await mkdir(join(home, "hook-decisions"), { recursive: true });
    await writeFile(
      join(home, "hook-decisions", "endpoint.json"),
      JSON.stringify({ version: 1, socketPath, token: "t", streamIncarnation: "i" }),
    );
  };

  beforeEach(async () => {
    home = await mkdtemp(join(tmpdir(), "nexus-hook-address-"));
    connect.mockReset();
  });
  afterEach(() => rm(home, { recursive: true, force: true }));

  it("connects to the published Windows pipe name unchanged", async () => {
    await publish(PIPE);
    const seen: string[] = [];
    connect.mockImplementation(() => serving([{ requestId: "r" }], seen));
    const client = createHookDecisionsClient({ nexusHome: home });
    await expect(client.list("s")).resolves.toEqual([{ requestId: "r" }]);
    expect(connect).toHaveBeenCalledExactlyOnceWith({ path: PIPE });
    expect(JSON.parse(seen[0]!)).toEqual({ token: "t", op: "list", sessionId: "s" });
    client.close();
  });

  it("waits for a busy pipe and then answers", async () => {
    await publish(PIPE);
    connect
      .mockImplementationOnce(() => refused("EBUSY"))
      .mockImplementationOnce(() => refused("ENOENT"))
      .mockImplementation(() => serving([]));
    const client = createHookDecisionsClient({ nexusHome: home });
    await expect(client.list("s")).resolves.toEqual([]);
    expect(connect).toHaveBeenCalledTimes(3);
    client.close();
  });

  it("gives up on a pipe that stays away and reports unavailable", async () => {
    await publish(PIPE);
    connect.mockImplementation(() => refused("ENOENT"));
    const client = createHookDecisionsClient({ nexusHome: home, timeoutMs: 60 });
    await expect(client.list("s")).rejects.toMatchObject({ name: "HookDecisionsUnavailableError" });
    client.close();
  });

  it("does not wait on a Unix socket path", async () => {
    await publish(join(home, "hook-decisions", "hook-decisions.sock"));
    connect.mockImplementation(() => refused("ECONNREFUSED"));
    const client = createHookDecisionsClient({ nexusHome: home });
    await expect(client.list("s")).rejects.toMatchObject({ name: "HookDecisionsUnavailableError" });
    // One attempt plus the existing single retry with a fresh address file.
    expect(connect).toHaveBeenCalledTimes(2);
    client.close();
  });
});
