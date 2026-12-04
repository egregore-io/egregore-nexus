// @vitest-environment node
import { EventEmitter } from "node:events";
import { createConnection } from "node:net";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  createManifestDaemonPushConnection,
  type DaemonPushConnection,
} from "@server/agui/daemonPushRelay.mjs";

vi.mock("node:fs", async (importOriginal) => ({
  ...await importOriginal<typeof import("node:fs")>(),
  existsSync: () => true,
}));
vi.mock("node:net", () => ({ createConnection: vi.fn() }));

class PushSocket extends EventEmitter {
  destroyed = false;
  write() { return true; }
  destroy() {
    if (this.destroyed) return;
    this.destroyed = true;
    queueMicrotask(() => this.emit("close"));
  }
  receive(...frames: unknown[]) {
    // One data event deliberately contains the entire burst: no OS chunking or timing races.
    this.emit("data", Buffer.concat(frames.map(encode)));
  }
}

function encode(frame: unknown): Buffer {
  const payload = Buffer.from(JSON.stringify(frame), "utf8");
  const header = Buffer.alloc(4);
  header.writeUInt32BE(payload.length);
  return Buffer.concat([header, payload]);
}

function hookFrame(id: number) {
  return { t: "agent.hook", event: { id } };
}

function burst(start: number, count: number) {
  return Array.from({ length: count }, (_, offset) => hookFrame(start + offset));
}

function sizedFrame(bytes: number) {
  const frame = { t: "agent.hook", event: { text: "" } };
  const padding = bytes - Buffer.byteLength(JSON.stringify(frame), "utf8");
  // Include multibyte text so the limit measures UTF-8 bytes, not JS characters.
  frame.event.text = "é".repeat(Math.floor(padding / 2)) + "x".repeat(padding % 2);
  return frame;
}

function deferred() {
  let resolve!: () => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<void>((yes, no) => { resolve = yes; reject = no; });
  return { promise, resolve, reject };
}

async function flushCallbacks() {
  for (let i = 0; i < 8; i++) await Promise.resolve();
}

const connections: DaemonPushConnection[] = [];
const sockets: PushSocket[] = [];

beforeEach(() => {
  vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
  vi.mocked(createConnection).mockImplementation(() => {
    const socket = new PushSocket();
    sockets.push(socket);
    return socket as unknown as ReturnType<typeof createConnection>;
  });
});

afterEach(async () => {
  for (const connection of connections.splice(0)) connection.close();
  await flushCallbacks();
  sockets.length = 0;
  vi.useRealTimers();
  vi.clearAllMocks();
});

function handshake(socket: PushSocket) {
  socket.emit("connect");
  socket.receive(
    { t: "ready", daemonBootId: "dispatch-test-boot" },
    { t: "agent.hook.ready", protocol: "nexus.agent-hook/v1" },
  );
}

async function connect(
  handler: (event: unknown) => void | Promise<void>,
  onError: (error: unknown) => void = () => {},
) {
  const connection = createManifestDaemonPushConnection({
    readManifest: async () => JSON.stringify({ path: "unused-fake-socket", token: "test" }),
  })!;
  connections.push(connection);
  const detach = connection.registerAgentHook!(handler, onError);
  await flushCallbacks();
  const socket = sockets.at(-1)!;
  handshake(socket);
  await connection.ready;
  return { connection, socket, detach };
}

async function reconnect() {
  await flushCallbacks();
  await vi.advanceTimersByTimeAsync(100);
  const socket = sockets.at(-1)!;
  handshake(socket);
  await flushCallbacks();
  return socket;
}

describe("agent hook dispatch", () => {
  it("delivers more than sixteen synchronous callbacks from one chunk once and in order", async () => {
    const received: unknown[] = [];
    const errors: unknown[] = [];
    const { socket } = await connect(event => { received.push(event); }, error => { errors.push(error); });

    socket.receive(...burst(0, 48));
    await flushCallbacks();

    expect(received).toEqual(burst(0, 48).map(frame => frame.event));
    expect(errors).toEqual([]);
  });

  it("completes undefined-returning callbacks before the next frame is routed", async () => {
    const order: string[] = [];
    const { connection, socket } = await connect(() => { order.push("hook"); });
    connection.subscribe({ lane: "agent", sessionId: "session", afterId: 0 }, {
      onFrame: () => { order.push("stream"); }, onError: () => {},
    });

    socket.receive(hookFrame(1), { t: "agent.update", sessionId: "session", streamEventId: 1 });

    expect(order).toEqual(["hook", "stream"]);
  });

  it("keeps sixteen unresolved calls bounded without blocking regular stream frames", async () => {
    const pending: ReturnType<typeof deferred>[] = [];
    const received: unknown[] = [];
    const errors: unknown[] = [];
    const stream: unknown[] = [];
    const { connection, socket } = await connect(event => {
      received.push(event);
      const work = deferred(); pending.push(work); return work.promise;
    }, error => { errors.push(error); });
    connection.subscribe({ lane: "agent", sessionId: "session", afterId: 0 }, {
      onFrame: frame => { stream.push(frame); }, onError: () => {},
    });
    const update = { t: "agent.update", sessionId: "session", streamEventId: 1 };

    socket.receive(...burst(0, 17), update);
    await flushCallbacks();
    expect(received).toEqual(burst(0, 16).map(frame => frame.event));
    expect(errors).toEqual([new Error("agent_hook_backpressure")]);
    expect(stream).toEqual([update]);

    pending[0]!.resolve();
    pending[0]!.resolve(); // Repeated settlement must not release a second reservation.
    await flushCallbacks();
    socket.receive(...burst(17, 2));
    await flushCallbacks();
    expect(received).toHaveLength(17);
    expect(received.at(-1)).toEqual({ id: 17 });
    expect(errors).toHaveLength(2);
    for (const work of pending) work.resolve();
    await flushCallbacks();
  });

  it("retains reservations for already-resolved promises until settlement", async () => {
    const received: unknown[] = [];
    const errors: unknown[] = [];
    const { socket } = await connect(event => {
      received.push(event); return Promise.resolve();
    }, error => { errors.push(error); });

    socket.receive(...burst(0, 17));
    await flushCallbacks();
    expect(received).toHaveLength(16);
    expect(errors).toEqual([new Error("agent_hook_backpressure")]);
    socket.receive(hookFrame(17));
    await flushCallbacks();
    expect(received.at(-1)).toEqual({ id: 17 });
  });

  it("releases synchronous failures immediately even when error reporting throws", async () => {
    const received: unknown[] = [];
    const failures: unknown[] = [];
    const failure = new Error("callback failed");
    const { socket } = await connect(event => {
      received.push(event); throw failure;
    }, error => { failures.push(error); throw new Error("error reporter failed"); });

    expect(() => socket.receive(...burst(0, 48))).not.toThrow();
    await flushCallbacks();
    expect(received).toHaveLength(48);
    expect(failures).toEqual(Array(48).fill(failure));
  });

  it("releases rejected callbacks even when error reporting throws", async () => {
    const pending: ReturnType<typeof deferred>[] = [];
    const failures: unknown[] = [];
    const failure = new Error("callback rejected");
    const { socket } = await connect(() => {
      const work = deferred(); pending.push(work); return work.promise;
    }, error => { failures.push(error); throw new Error("error reporter failed"); });

    socket.receive(...burst(0, 16));
    await flushCallbacks();
    for (const work of pending) work.reject(failure);
    await flushCallbacks();
    socket.receive(...burst(16, 16));
    await flushCallbacks();
    expect(pending).toHaveLength(32);
    expect(failures).toEqual(Array(16).fill(failure));
    for (const work of pending) work.resolve();
    await flushCallbacks();
  });

  it("contains a throwing backpressure reporter and keeps stream routing live", async () => {
    const work = deferred();
    const stream: unknown[] = [];
    const { connection, socket } = await connect(() => work.promise, () => { throw new Error("report failed"); });
    connection.subscribe({ lane: "agent", sessionId: "session", afterId: 0 }, {
      onFrame: frame => { stream.push(frame); }, onError: () => {},
    });
    const update = { t: "agent.update", sessionId: "session", streamEventId: 1 };

    expect(() => socket.receive(...burst(0, 17), update)).not.toThrow();
    expect(stream).toEqual([update]);
    work.resolve();
    await flushCallbacks();
  });

  it("accepts an eight-MiB UTF-8 frame and rejects a frame one byte larger", async () => {
    let received = 0;
    const errors: unknown[] = [];
    const { socket } = await connect(() => { received++; }, error => { errors.push(error); });

    socket.receive(sizedFrame(8 * 1024 * 1024), sizedFrame(8 * 1024 * 1024 + 1), hookFrame(1));
    await flushCallbacks();
    expect(received).toBe(2);
    expect(errors).toEqual([new Error("agent_hook_backpressure")]);
  });

  it("keeps sixteen MiB of unresolved frames bounded and releases exact byte reservations", async () => {
    const pending: ReturnType<typeof deferred>[] = [];
    const errors: unknown[] = [];
    const { socket } = await connect(() => {
      const work = deferred(); pending.push(work); return work.promise;
    }, error => { errors.push(error); });

    socket.receive(sizedFrame(8 * 1024 * 1024), sizedFrame(8 * 1024 * 1024), hookFrame(1));
    await flushCallbacks();
    expect(pending).toHaveLength(2);
    expect(errors).toEqual([new Error("agent_hook_backpressure")]);
    pending[0]!.resolve();
    pending[0]!.resolve();
    await flushCallbacks();
    socket.receive(sizedFrame(8 * 1024 * 1024), hookFrame(2));
    await flushCallbacks();
    expect(pending).toHaveLength(3);
    expect(errors).toHaveLength(2);
    for (const work of pending) work.resolve();
    await flushCallbacks();
  });

  it("stops dispatching later frames in a chunk when its callback detaches", async () => {
    const received: unknown[] = [];
    let detach!: () => void;
    const fixture = await connect(event => { received.push(event); detach(); });
    detach = fixture.detach;

    fixture.socket.receive(...burst(0, 32));
    await flushCallbacks();
    expect(received).toEqual([{ id: 0 }]);
  });

  it("does not report detached callback failures to a replacement registration", async () => {
    const oldWork = deferred();
    const oldErrors: unknown[] = [];
    const newErrors: unknown[] = [];
    const { connection, socket, detach } = await connect(() => oldWork.promise, error => { oldErrors.push(error); });
    socket.receive(hookFrame(0));
    await flushCallbacks();
    detach();
    await flushCallbacks();
    let received = 0;
    connection.registerAgentHook!(() => { received++; }, error => { newErrors.push(error); });
    const replacement = await reconnect();
    oldWork.reject(new Error("stale registration failure"));
    await flushCallbacks();
    replacement.receive(...burst(1, 32));
    await flushCallbacks();

    expect(received).toBe(32);
    expect(oldErrors).toEqual([]);
    expect(newErrors).toEqual([]);
  });

  it("fences failures from the replaced socket while releasing its pending reservations", async () => {
    const pending: ReturnType<typeof deferred>[] = [];
    const errors: unknown[] = [];
    const { socket } = await connect(() => {
      const work = deferred(); pending.push(work); return work.promise;
    }, error => { errors.push(error); });
    socket.receive(...burst(0, 16));
    await flushCallbacks();
    socket.destroy();
    const replacement = await reconnect();
    expect(errors).toEqual([new Error("agent_hook_disconnected")]);

    for (const work of pending) work.reject(new Error("old socket callback failed"));
    await flushCallbacks();
    replacement.receive(...burst(16, 17));
    await flushCallbacks();
    expect(pending).toHaveLength(32);
    expect(errors).toEqual([new Error("agent_hook_disconnected"), new Error("agent_hook_backpressure")]);
    for (const work of pending) work.resolve();
    await flushCallbacks();
  });
});
