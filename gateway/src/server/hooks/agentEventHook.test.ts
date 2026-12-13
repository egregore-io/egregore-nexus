import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { createManifestDaemonPushConnection } from "../agui/daemonPushRelay.mjs";
import { AgentEventHook, agentHookConfig } from "./agentEventHook";

const event = { protocol: "nexus.agent-hook/v1", invocationId: "call_1",
  binding: { agentId: "a_exact", runtimeId: "s_exact", sessionId: "s_exact" },
  document: { kind: "tool_call", data: { id: "", output: "", status: null } } };
const result = (request: any) => ({ protocol: request.protocol, requestId: request.requestId,
  invocationId: request.invocationId, generation: request.generation, result: { action: "continue" } });
const cleanup: (() => Promise<unknown>)[] = [];
afterEach(async () => { for (const close of cleanup.splice(0).reverse()) await close(); vi.unstubAllEnvs(); });

describe("automatic agent event hooks", () => {
  it("invokes the configured callback with exact identity/content and no Core receipt or cursor", async () => {
    const invoke = vi.fn(async (request) => result(request));
    const close = vi.fn(async () => undefined);
    const hook = new AgentEventHook({ command: [process.execPath], generation: "script_1" },
      () => ({ invoke, close, closed: new Promise(() => undefined) }));
    cleanup.push(() => hook.close());
    await hook.handle(event);
    expect(invoke).toHaveBeenCalledTimes(1);
    expect(invoke.mock.calls[0]![0]).toEqual({ protocol: "nexus.processing/v1", requestId: "call_1",
      invocationId: "call_1", generation: "script_1", event: "agent.output",
      binding: event.binding, document: event.document });
    expect(hook.health()).toEqual({ state: "active", error: null });
  });

  it("joins its child and rejects subsequent calls, without replaying a failed event", async () => {
    const invoke = vi.fn(async () => { throw new Error("private native data"); });
    let finish!: () => void;
    const joining = new Promise<void>(resolve => { finish = resolve; });
    const hook = new AgentEventHook({ command: [process.execPath], generation: "script_1" },
      () => ({ invoke, close: () => joining, closed: joining }));
    const pending = hook.handle(event).catch(error => error);
    await vi.waitFor(() => expect(invoke).toHaveBeenCalledTimes(1));
    let settled = false;
    const closing = hook.close().then(() => { settled = true; });
    await Promise.resolve(); expect(settled).toBe(false);
    finish(); await closing; await pending;
    await expect(hook.handle(event)).rejects.toThrow("unavailable");
    expect(invoke).toHaveBeenCalledTimes(1);
  });

  it("rejects transforms in the observational hook without changing source content", async () => {
    const original = structuredClone(event);
    const hook = new AgentEventHook({ command: [process.execPath], generation: "script_1" },
      () => ({ invoke: async request => ({ ...result(request), result: { action: "replace", document: { ...event.document,
        data: { ...event.document.data, output: "changed" } } } }), close: async () => {}, closed: new Promise(() => {}) }));
    cleanup.push(() => hook.close());
    await expect(hook.handle(event)).rejects.toThrow();
    expect(event).toEqual(original);
  });

  it("does not start anything without configuration; rejects ambiguous or relative commands", () => {
    expect(agentHookConfig({})).toBeNull();
    expect(() => agentHookConfig({ NEXUS_AGENT_OUTPUT_HOOK: '["python"]' })).toThrow();
    expect(() => agentHookConfig({ NEXUS_AGENT_OUTPUT_HOOK: '[]' })).toThrow();
    expect(agentHookConfig({ NEXUS_AGENT_OUTPUT_HOOK: JSON.stringify({ python: process.execPath, script: "/hook.py" }) }))
      .toMatchObject({ command: [process.execPath, "-I", "-m", "egregore.nexus.hooks.runner", "--script", "/hook.py",
        "--generation", expect.any(String)], generation: expect.any(String) });
  });

  it("the actual private socket dispatches hooks without session subscriptions, catchup, or a reply", async () => {
    const dir = await mkdtemp(join(tmpdir(), "agent-hook-"));
    const path = join(dir, "core.sock");
    const frames: any[] = []; const sockets = new Set<Socket>();
    let peer!: Socket;
    const send = (socket: Socket, value: unknown) => {
      const data = Buffer.from(JSON.stringify(value)); const header = Buffer.alloc(4); header.writeUInt32BE(data.length);
      socket.write(Buffer.concat([header, data]));
    };
    const server = createServer(socket => {
      peer = socket; sockets.add(socket); socket.on("close", () => sockets.delete(socket)); let buffer = Buffer.alloc(0);
      socket.on("data", chunk => {
        buffer = Buffer.concat([buffer, chunk]);
        while (buffer.length >= 4 && buffer.length >= 4 + buffer.readUInt32BE(0)) {
          const length = buffer.readUInt32BE(0); const frame = JSON.parse(buffer.subarray(4, 4 + length).toString());
          buffer = buffer.subarray(4 + length); frames.push(frame);
          if (frame.t === "hello") {
            send(socket, { t: "ready", version: 1, daemonBootId: "boot_1", resume: "store" });
            send(socket, { t: "agent.hook.ready", protocol: "nexus.agent-hook/v1" });
          }
        }
      });
    });
    await new Promise<void>(resolve => server.listen(path, resolve));
    cleanup.push(async () => { for (const socket of sockets) socket.destroy(); await new Promise<void>(resolve => server.close(() => resolve())); await rm(dir, { recursive: true, force: true }); });
    vi.stubEnv("NEXUS_HOME", dir);
    await writeFile(join(dir, "gateway-stream-endpoint.json"), JSON.stringify({ path, token: "private", daemonBootId: "boot_1" }));
    const connection = createManifestDaemonPushConnection()!;
    cleanup.push(async () => connection.close());
    const callback = vi.fn(async () => {}); const failure = vi.fn();
    connection.registerAgentHook!(callback, failure);
    await connection.ready;
    await vi.waitFor(() => expect(frames.some(frame => frame.t === "hello" && frame.hooks?.events.includes("agent.output"))).toBe(true));
    send(peer, { t: "agent.hook", event });
    await vi.waitFor(() => expect(callback).toHaveBeenCalledExactlyOnceWith(event));
    send(peer, { t: "agent.update", sessionId: "s_exact", streamEventId: 1, kind: "text", data: { text: "old catchup" } });
    await new Promise(resolve => setTimeout(resolve, 20));
    expect(callback).toHaveBeenCalledTimes(1); expect(failure).not.toHaveBeenCalled();
    expect(frames.every(frame => frame.t === "hello" && frame.subscriptions.length === 0)).toBe(true);
  });
});
