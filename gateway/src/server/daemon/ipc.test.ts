import { mkdtemp, mkdir, rm, writeFile } from "node:fs/promises";
import net from "node:net";
import os from "node:os";
import path from "node:path";

import {
  callDaemonCommand,
  callDaemonEnqueue,
  callDaemonQuery,
  GatewayIpcSummaryCounter,
  isRoutineGatewayIpcSuccess,
  openDaemonAcpChannel,
  readDaemonBootId,
  type DaemonIpcRequest,
} from "./ipc";

interface Fixture {
  home: string;
  requests: DaemonIpcRequest[];
  close: () => Promise<void>;
}

async function fixture(result: unknown, respond = true): Promise<Fixture> {
  const home = await mkdtemp(path.join(os.tmpdir(), "nexus-gateway-ipc-"));
  await mkdir(home, { recursive: true });
  const socketPath = process.platform === "win32"
    ? `\\\\.\\pipe\\nexus-gateway-ipc-${process.pid}-${Date.now()}`
    : path.join(home, "daemon-ipc.sock");
  const requests: DaemonIpcRequest[] = [];
  const sockets = new Set<net.Socket>();
  const server = net.createServer((socket) => {
    sockets.add(socket);
    socket.once("close", () => sockets.delete(socket));
    let pending = Buffer.alloc(0);
    socket.on("data", (chunk) => {
      pending = Buffer.concat([pending, chunk]);
      if (pending.length < 4) return;
      const length = pending.readUInt32BE(0);
      if (pending.length < length + 4) return;
      const request = JSON.parse(
        pending.subarray(4, length + 4).toString("utf8"),
      ) as DaemonIpcRequest;
      requests.push(request);
      if (!respond) return;
      const payload = Buffer.from(JSON.stringify({
        version: 1,
        requestId: request.requestId,
        result,
      }));
      const frame = Buffer.allocUnsafe(payload.length + 4);
      frame.writeUInt32BE(payload.length, 0);
      payload.copy(frame, 4);
      socket.end(frame);
    });
  });
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(socketPath, resolve);
  });
  await writeFile(
    path.join(home, "daemon-ipc-endpoint.json"),
    JSON.stringify({
      version: 1,
      path: socketPath,
      token: "boot-token",
      daemonBootId: "boot-test",
      createdAt: 1,
    }),
  );
  return {
    home,
    requests,
    close: async () => {
      for (const socket of sockets) socket.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
      await rm(home, { recursive: true, force: true });
    },
  };
}

const caller = {
  name: "Alex",
  project: "metadata-only",
  sessionId: "local-operator",
  runtimeId: "local-operator",
  kind: "human" as const,
  tier: "admin" as const,
};

describe("gateway daemon IPC", () => {
  it("encodes only explicit bootstrap intent in the ordinary authenticated upgrade", async () => {
    const target={agentId:'a',runtimeId:'r',sessionId:'s'};
    const profile={version:1,protocolVersion:1,target:{...target,conversationId:null},access:'control',framing:'u32be-jsonrpc',backend:'native-acp',sendMethods:['initialize','authenticate'],limitations:[],profile:{protocolVersion:1,liveBufferCapacity:8},limits:{maxFrameBytes:16*1024*1024,queuedFramesPerDirection:16,maxIngressQueuedBytes:32*1024*1024,maxEgressQueuedBytes:32*1024*1024}};
    for (const intent of [undefined,'initial-launch-authentication'] as const) {
      const f=await fixture(profile);
      try {
        const channel=await openDaemonAcpChannel(target,caller,{nexusHome:f.home,intent});
        await channel.close();
        const call=f.requests[0]!.call;
        expect(call).toEqual({mode:'query',method:'agent.acp.channel.open',params:{protocolVersion:1,...target,access:'control',...(intent===undefined?{}:{intent})}});
      } finally {await f.close();}
    }
  });
  it("cancels a held IPC request and closes its owned socket without replay", async () => {
    const fx = await fixture(null, false);
    try {
      const controller = new AbortController();
      const call = callDaemonQuery("agent.acp.call", {}, caller, { nexusHome: fx.home, signal: controller.signal, timeoutMs: 1_000 });
      const rejected = expect(call).rejects.toThrow("cancelled; mutation outcome may be unknown");
      await vi.waitFor(() => expect(fx.requests).toHaveLength(1));
      controller.abort(); await rejected;
      expect(fx.requests).toHaveLength(1);
    } finally { await fx.close(); }
  });
  it("reads the daemon boot epoch from the selected Nexus home", async () => {
    const fx = await fixture(null);
    try {
      await expect(readDaemonBootId({ nexusHome: fx.home })).resolves.toBe("boot-test");
      expect(fx.requests).toEqual([]);
    } finally {
      await fx.close();
    }
  });

  it("sends one bounded command frame and returns the held daemon result", async () => {
    const fx = await fixture({ messageId: "m_1", delivered: 1 });
    try {
      await expect(callDaemonCommand(
        "message.post.send",
        { to: { verb: "dm", name: "blake" }, body: "hello" },
        caller,
        {
          nexusHome: fx.home,
          commandId: "cmd_gateway_1",
          requestId: "rpc_gateway_1",
          timeoutMs: 1_000,
        },
      )).resolves.toEqual({ messageId: "m_1", delivered: 1 });
      expect(fx.requests).toEqual([{
        version: 1,
        token: "boot-token",
        requestId: "rpc_gateway_1",
        caller,
        call: {
          mode: "command",
          commandId: "cmd_gateway_1",
          kind: "message.post.send",
          params: { to: { verb: "dm", name: "blake" }, body: "hello" },
        },
      }]);
    } finally {
      await fx.close();
    }
  });

  it("routes read calls through the same endpoint without command fields", async () => {
    const fx = await fixture({ members: [] });
    try {
      await expect(callDaemonQuery("members", {}, caller, {
        nexusHome: fx.home,
        requestId: "rpc_gateway_members",
        timeoutMs: 1_000,
      })).resolves.toEqual({ members: [] });
      expect(fx.requests[0]?.call).toEqual({
        mode: "query",
        method: "members",
        params: {},
      });
    } finally {
      await fx.close();
    }
  });

  it("requests a durable enqueue receipt without waiting for execution", async () => {
    const receipt = {
      commandId: "cmd_prompt_1",
      status: "pending",
      createdAt: 1,
      revision: 1,
      sessionId: "s_target",
      seq: 4,
    };
    const fx = await fixture(receipt);
    try {
      await expect(callDaemonEnqueue(
        "harness.prompt",
        { name: "blake", text: "next" },
        caller,
        {
          nexusHome: fx.home,
          commandId: "cmd_prompt_1",
          idempotencyKey: "client-prompt-1",
          requestId: "rpc_prompt_1",
          timeoutMs: 1_000,
        },
      )).resolves.toEqual(receipt);
      expect(fx.requests[0]?.call).toEqual({
        mode: "enqueue",
        commandId: "cmd_prompt_1",
        kind: "harness.prompt",
        params: { name: "blake", text: "next" },
        idempotencyKey: "client-prompt-1",
      });
    } finally {
      await fx.close();
    }
  });

  it("summarizes fast routine plugin.db.query/execute calls and keeps slow or other calls individual", () => {
    expect(isRoutineGatewayIpcSuccess("query", "plugin.db.query", 4)).toBe(true);
    expect(isRoutineGatewayIpcSuccess("query", "plugin.db.execute", 2)).toBe(true);
    expect(isRoutineGatewayIpcSuccess("query", "plugin.db.query", 250)).toBe(false);
    expect(isRoutineGatewayIpcSuccess("query", "plugin.db.execute", 250)).toBe(false);
    expect(isRoutineGatewayIpcSuccess("query", "plugin.db.batch", 2)).toBe(false);
    expect(isRoutineGatewayIpcSuccess("command", "bus.send", 2)).toBe(false);

    const start = 1_000_000;
    const counter = new GatewayIpcSummaryCounter(start);
    let flushes = 0;
    let lastFlush = null;
    for (let i = 0; i < 500; i += 1) {
      const op = i % 2 === 0 ? "plugin.db.query" : "plugin.db.execute";
      const res = counter.record(op, (i % 15) + 1, start + i * 20);
      if (res) {
        flushes += 1;
        lastFlush = res;
      }
    }
    expect(flushes).toBe(1);
    expect(lastFlush).toEqual({
      totalCalls: 500,
      windowSecs: 9,
      operations: "plugin.db.execute=250 (max=15ms), plugin.db.query=250 (max=15ms)",
    });

    // Also flushes on 60s window elapsed even with fewer than 500 calls.
    expect(counter.record("plugin.db.query", 7, start + 10_000)).toBeNull();
    expect(counter.record("plugin.db.execute", 11, start + 70_000)).toEqual({
      totalCalls: 2,
      windowSecs: 60,
      operations: "plugin.db.execute=1 (max=11ms), plugin.db.query=1 (max=7ms)",
    });
  });
});
